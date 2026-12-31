//! JSON Schema serialisation + Confluent wire-format framing.
//!
//! Provides [`JsonSchemaEncoder`] and [`JsonSchemaDecoder`] which combine
//! [JSON Schema (draft 2020-12)][draft] validation with automatic schema
//! registration and Confluent 5-byte wire-format framing.
//!
//! Validation is performed by the [`jsonschema`] crate, which implements
//! drafts 4, 6, 7, 2019-09, and 2020-12. Both encoder and decoder cache the
//! compiled [`jsonschema::Validator`] so repeated calls do not re-compile the
//! schema.
//!
//! [draft]: https://json-schema.org/draft/2020-12
//!
//! # Feature requirement
//!
//! This module is gated behind the **`json`** Cargo feature:
//!
//! ```toml
//! [dependencies]
//! schemreg = { version = "0.13", features = ["json"] }
//! ```
//!
//! # Layered model
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │ JsonSchemaEncoder / JsonSchemaDecoder (this module)          │
//! │  • Optional JSON Schema validation (jsonschema draft 2020-12)│
//! │  • Register / look up schema in Confluent registry           │
//! │  • Wrap / strip Confluent 5-byte wire-format header          │
//! └─────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Examples
//!
//! ## Round-trip encode and decode
//!
//! ```rust,ignore
//! use serde_json::json;
//! use schemreg::json::{JsonSchemaDecoder, JsonSchemaEncoder};
//!
//! const SCHEMA: &str = r#"{
//!     "$schema": "https://json-schema.org/draft/2020-12/schema",
//!     "type": "object",
//!     "properties": {
//!         "id":   { "type": "integer" },
//!         "name": { "type": "string" }
//!     },
//!     "required": ["id", "name"]
//! }"#;
//!
//! let encoder = JsonSchemaEncoder::builder()
//!     .registry(registry.clone())
//!     .schema(SCHEMA)
//!     .build()?;
//!
//! let value = json!({"id": 1, "name": "Widget"});
//! let framed = encoder.encode(&value, "orders", EncodeTarget::Value, ()).await?;
//!
//! let decoder = JsonSchemaDecoder::new(registry);
//! let decoded: serde_json::Value = decoder.decode(framed).await?;
//! assert_eq!(decoded, json!({"id": 1, "name": "Widget"}));
//! ```

use std::sync::Arc;

/// The `serde_json` this module is built on, re-exported for its
/// [`Value`] and `json!`.
pub use serde_json;

use bytes::Bytes;
use jsonschema::Validator;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::cache::DEFAULT_CACHE_CAPACITY;
use crate::cache_inner::InMemoryCache;
use crate::contract::{Direction, Records};
use crate::error::{Result, SchemaRegError};
use crate::resolver::{
    ContractPolicy, Framing, SchemaResolution, resolve_subject_schema, subject_resolution_cancelled,
};
use crate::rules::CompiledRules;
use crate::subject::SubjectNameStrategy;
use crate::traits::SchemaRegistryClient;
use crate::types::{EncodeTarget, SchemaId, SchemaKey, SchemaReference, SchemaType};
use crate::wire::{
    RecordHeaders, SchemaIdPlacement, WireRecord, check_headers, frame_record, unframe,
};

/// Maximum depth the reference resolver will follow.
///
/// Nothing in the Confluent API forbids a reference cycle `A → B → A`, and
/// following one would recurse until the stack ran out.
const MAX_REFERENCE_DEPTH: usize = 32;

/// Maximum number of referenced schemas resolved for a single root schema.
const MAX_REFERENCES: usize = 256;

// ── Reference resolution ──────────────────────────────────────────────────

/// The referenced schemas a root schema needs, indexed by the `$ref` strings
/// that can reach them.
///
/// Confluent stores a referencing JSON Schema exactly as written, so a document
/// whose `$ref` points at `https://example.com/address.json` is **not**
/// compilable on its own — the target lives under another subject.
/// [`SchemaReference::name`](crate::SchemaReference::name) is that `$ref`
/// string, so the reference list is the map from `$ref` to subject.
///
/// `jsonschema` resolves a relative `$ref` against a base URI before asking the
/// retriever, so `"address.json"` arrives as `json-schema:///address.json`.
/// Strip only the library's synthetic base. Distinct origins or directories
/// must never share schemas just because their file names match.
#[derive(Debug, Default)]
struct ReferenceSet {
    by_key: std::collections::HashMap<String, Value>,
}

impl ReferenceSet {
    /// Index `schema` under its declared reference name.
    ///
    /// The same document arriving twice — a diamond, or one schema registered
    /// under two subjects — is one document. Two *different* documents under
    /// one name are rejected: a `$ref` resolves to exactly one thing, and
    /// keeping whichever landed last would validate against a document the
    /// author never named.
    fn insert(&mut self, name: &str, schema: Value) -> Result<()> {
        let full = self.by_key.len() >= MAX_REFERENCES;
        match self.by_key.entry(name.to_string()) {
            std::collections::hash_map::Entry::Occupied(existing) => {
                if *existing.get() != schema {
                    return Err(SchemaRegError::config(format!(
                        "two different documents were supplied for the JSON Schema reference \
                         '{name}'; a `$ref` resolves to one document, so the set must agree on \
                         it (a reference closure spanning two versions of the same subject does \
                         not)"
                    )));
                }
            }
            std::collections::hash_map::Entry::Vacant(slot) => {
                if full {
                    return Err(SchemaRegError::config(format!(
                        "JSON Schema pulls in more than {MAX_REFERENCES} referenced schemas"
                    )));
                }
                slot.insert(schema);
            }
        }
        Ok(())
    }

    fn lookup(&self, uri: &str) -> Option<&Value> {
        self.by_key
            .get(uri)
            .or_else(|| self.by_key.get(uri.strip_prefix("json-schema:///")?))
    }
}

impl jsonschema::Retrieve for ReferenceSet {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> std::result::Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        let key = uri.to_string();
        self.lookup(&key).cloned().ok_or_else(|| {
            format!(
                "JSON Schema reference '{key}' was not supplied. Register it under a subject \
                 and name it in the schema's `references` list, or pass it to \
                 JsonSchemaEncoderBuilder::dependencies"
            )
            .into()
        })
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────

/// Compile a JSON Schema together with the schemas it references.
///
/// Uses the most recent draft supported by the document's `$schema` keyword
/// (falling back to draft 2020-12 when absent). Errors are mapped to
/// [`SchemaRegError::config`].
///
/// Remote retrieval stays impossible: `jsonschema` is built without
/// `resolve-http`, and the retriever installed here only ever answers from
/// `refs`. A `$ref` to a URL nobody supplied is a compile error, not an
/// outbound request.
fn compile_schema_with_refs(schema_str: &str, refs: ReferenceSet) -> Result<Validator> {
    let schema: Value = serde_json::from_str(schema_str)
        .map_err(|e| SchemaRegError::config(format!("invalid JSON Schema (parse): {e}")))?;
    // A downstream crate can enable HTTP/file support via feature unification.
    // Always install our closed retriever, even for an empty reference set.
    jsonschema::options()
        .with_retriever(refs)
        .build(&schema)
        .map_err(|e| {
            SchemaRegError::config(format!(
                "invalid JSON Schema (compile, with referenced schemas): {e}"
            ))
        })
}

/// Parse each `(name, schema JSON)` pair into a [`ReferenceSet`].
fn reference_set_from_pairs(deps: &[(String, String)]) -> Result<ReferenceSet> {
    let mut set = ReferenceSet::default();
    for (name, schema) in deps {
        let value: Value = serde_json::from_str(schema).map_err(|e| {
            SchemaRegError::config(format!(
                "invalid JSON Schema for referenced schema '{name}': {e}"
            ))
        })?;
        set.insert(name, value)?;
    }
    Ok(set)
}

/// Depth-first fetch of every schema transitively referenced by `references`.
///
/// Mirrors the Avro resolver: visited `(subject, version)` pairs are tracked, so
/// a diamond dependency is fetched once and a cycle terminates instead of
/// recursing forever.
async fn collect_reference_closure<C: SchemaRegistryClient>(
    registry: &C,
    references: &[SchemaReference],
    depth: usize,
    visited: &mut std::collections::HashSet<(String, i32)>,
    out: &mut ReferenceSet,
) -> Result<()> {
    if references.is_empty() {
        return Ok(());
    }
    if depth >= MAX_REFERENCE_DEPTH {
        return Err(SchemaRegError::config(format!(
            "JSON Schema references nest deeper than {MAX_REFERENCE_DEPTH} levels; \
             the registry likely contains a reference cycle"
        )));
    }

    for reference in references {
        if !visited.insert((reference.subject.clone(), reference.version.as_i32())) {
            continue;
        }

        if visited.len() > MAX_REFERENCES {
            return Err(SchemaRegError::config(format!(
                "JSON Schema pulls in more than {MAX_REFERENCES} referenced schemas"
            )));
        }
        let referenced = registry
            .get_schema_by_version(&reference.subject, reference.version)
            .await?;

        Box::pin(collect_reference_closure(
            registry,
            &referenced.references,
            depth + 1,
            visited,
            out,
        ))
        .await?;

        let value: Value = serde_json::from_str(&referenced.schema)
            .map_err(|_| SchemaRegError::config("invalid JSON in registry reference"))?;
        out.insert(&reference.name, value)
            .map_err(|_| SchemaRegError::config("conflicting registry references"))?;
    }
    Ok(())
}

async fn writer_validator<C: SchemaRegistryClient>(
    registry: &C,
    writer: &crate::types::Schema,
) -> Result<Validator> {
    let mut refs = ReferenceSet::default();
    collect_reference_closure(
        registry,
        &writer.references,
        0,
        &mut std::collections::HashSet::new(),
        &mut refs,
    )
    .await?;
    compile_schema_with_refs(&writer.schema, refs)
        .map_err(|_| SchemaRegError::config("invalid registry JSON Schema or unresolved reference"))
}

// Avoid rendering input values or collecting an unbounded list of failures.
fn validate(validator: &Validator, value: &Value) -> Result<()> {
    if validator.is_valid(value) {
        Ok(())
    } else {
        Err(SchemaRegError::wire_format("JSON Schema validation failed"))
    }
}

// ── JsonSchemaEncoder ─────────────────────────────────────────────────────

/// Cached subject-resolution entry for the encoder.
struct EncoderEntry {
    key: SchemaKey,
    /// Only needed if latest differs from the local contract.
    writer: Option<Validator>,
    rules: CompiledRules,
}

/// Serialises [`serde_json::Value`] (or any `serde::Serialize` type) to
/// Confluent-framed JSON bytes.
///
/// On the first call for a given subject the encoder registers the JSON Schema
/// with the registry, caches the assigned schema ID, and caches the compiled
/// [`jsonschema::Validator`].  Subsequent encodes hit only a bounded in-memory
/// cache — no registry call, no re-compilation. Concurrent first-encodes for
/// one subject coalesce behind a single registration.
///
/// When built with `validate(true)` (the default), every value is
/// validated against the JSON Schema before serialisation.  Disable with
/// `validate(false)` if you trust your producers and want maximum
/// throughput.
///
/// # Subject name resolution
///
/// The subject is derived from `topic` and [`EncodeTarget`] according to the
/// configured [`SubjectNameStrategy`].  For [`RecordName`] and
/// [`TopicRecordName`] strategies the record name must be supplied via
/// [`JsonSchemaEncoderBuilder::record_name`].
///
/// [`RecordName`]: crate::SubjectNameStrategy::RecordName
/// [`TopicRecordName`]: crate::SubjectNameStrategy::TopicRecordName
pub struct JsonSchemaEncoder<C> {
    registry: C,
    schema_str: String,
    validator: Validator,
    has_dependencies: bool,
    record_name: Option<String>,
    strategy: SubjectNameStrategy,
    references: Vec<SchemaReference>,
    validate_on_encode: bool,
    resolution: SchemaResolution,
    framing: Framing,
    placement: SchemaIdPlacement,
    contract: ContractPolicy,
    /// Bounded, coalescing `subject → (identifier, compiled validator)` cache.
    cache: InMemoryCache<String, EncoderEntry>,
}

impl<C> std::fmt::Debug for JsonSchemaEncoder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JsonSchemaEncoder")
            .field("record_name", &self.record_name)
            .field("strategy", &self.strategy)
            .field("validate_on_encode", &self.validate_on_encode)
            .field("resolution", &self.resolution)
            .field("framing", &self.framing)
            .finish_non_exhaustive()
    }
}

impl<C: SchemaRegistryClient> JsonSchemaEncoder<C> {
    /// Create a builder for `JsonSchemaEncoder`.
    pub fn builder() -> JsonSchemaEncoderBuilder<C> {
        JsonSchemaEncoderBuilder::new()
    }

    /// Return the cached identifier for `subject`, if it has been resolved.
    ///
    /// Returns `None` for subjects not yet encountered or not yet resolved.
    /// Useful for observability without triggering a registration.
    #[must_use]
    pub fn cached_schema_key(&self, subject: &str) -> Option<SchemaKey> {
        self.cache.peek(&subject.to_string()).map(|e| e.key)
    }

    /// Return the cached schema ID for `subject`, if it has been resolved
    /// **and** framed as a numeric ID (`None` under [`Framing::SchemaGuid`]).
    #[must_use]
    pub fn cached_schema_id(&self, subject: &str) -> Option<SchemaId> {
        self.cached_schema_key(subject).and_then(SchemaKey::as_id)
    }

    /// Number of `subject → identifier` mappings currently cached.
    pub fn cached_subject_count(&self) -> usize {
        self.cache.len()
    }

    /// Hit, miss, eviction and fill counters of the subject cache; see
    /// [`CacheStats`](crate::CacheStats).
    #[must_use]
    pub fn stats(&self) -> crate::CacheStats {
        self.cache.stats()
    }

    /// Forget the cached identifier for `subject`, forcing the next encode to
    /// resolve it again — the way to pick up a newer version under
    /// [`SchemaResolution::UseLatestVersion`] without a restart.
    pub fn invalidate_subject(&self, subject: &str) {
        self.cache.invalidate(&subject.to_string());
    }

    /// Resolve subject → cached entry, registering the schema if needed.
    ///
    /// Concurrent callers for the same subject coalesce behind a single leader
    /// registration, preventing duplicate schema-register RPCs under high
    /// concurrency. Cancellation of the leader wakes every waiter with an error.
    async fn resolve_subject(&self, subject: &str) -> Result<Arc<EncoderEntry>> {
        self.cache
            .get_or_fetch(subject.to_string(), || async {
                let resolved = resolve_subject_schema(
                    &self.registry,
                    self.resolution,
                    self.framing,
                    subject,
                    &self.schema_str,
                    SchemaType::Json,
                    &self.references,
                    &self.contract,
                )
                .await?;
                let writer = match resolved.latest {
                    Some(schema)
                        if self.validate_on_encode
                            && (schema.schema.as_ref() != self.schema_str
                                || !schema.references.is_empty()
                                || !self.references.is_empty()
                                || self.has_dependencies) =>
                    {
                        Some(writer_validator(&self.registry, &schema).await?)
                    }
                    _ => None,
                };
                Ok(Arc::new(EncoderEntry {
                    key: resolved.key,
                    writer,
                    rules: resolved.rules,
                }))
            })
            .await
    }

    /// The subject `topic` and `target` map to under the configured strategy.
    fn subject(&self, topic: &str, target: EncodeTarget) -> Result<String> {
        self.strategy
            .subject_name(topic, self.record_name.as_deref(), target)
    }

    /// The cached entry for `subject`, without ever resolving it.
    fn cached_entry(&self, subject: String) -> Result<Arc<EncoderEntry>> {
        self.cache
            .get(&subject)
            .ok_or_else(|| SchemaRegError::subject_not_prepared(subject))
    }

    /// Validate (when enabled) and serialise a [`Value`] for a resolved subject.
    fn serialise_value(&self, entry: &EncoderEntry, value: &Value) -> Result<Vec<u8>> {
        if self.validate_on_encode {
            validate(&self.validator, value)?;
            if let Some(writer) = &entry.writer {
                validate(writer, value)?;
            }
        }
        entry.rules.check_json(value)?;
        serde_json::to_vec(value)
            .map_err(|e| SchemaRegError::wire_format(format!("JSON serialization failed: {e}")))
    }

    /// Validate (when enabled) and serialise any `Serialize` value; skips the
    /// intermediate [`Value`] when there is nothing to validate.
    fn serialise<T: Serialize + ?Sized>(&self, entry: &EncoderEntry, value: &T) -> Result<Vec<u8>> {
        if self.validate_on_encode || !entry.rules.is_empty() {
            return self.serialise_value(entry, &to_json_value(value)?);
        }
        serde_json::to_vec(value)
            .map_err(|e| SchemaRegError::wire_format(format!("JSON serialization failed: {e}")))
    }

    /// Resolve the subject for `topic` and `target` now, exactly as the first
    /// [`encode`](Self::encode) would, and return the identifier it frames with.
    ///
    /// Call it at startup: a [`LookupOnly`](SchemaResolution::LookupOnly)
    /// producer whose schema is not registered fails here rather than on its
    /// first record, and the synchronous [`try_encode`](Self::try_encode) works
    /// while the entry stays cached.
    ///
    /// # Errors
    ///
    /// As [`encode`](Self::encode), minus validation and serialisation.
    #[tracing::instrument(name = "schemreg.prepare", level = "debug", skip_all, fields(schemreg.codec = "json", schemreg.target = %target))]
    pub async fn prepare(&self, topic: &str, target: EncodeTarget) -> Result<SchemaKey> {
        let subject = self.subject(topic, target)?;
        Ok(self.resolve_subject(&subject).await?.key)
    }

    /// Validate and serialize `value` to JSON, frame it with the subject's
    /// identifier, and bring the record's `headers` in line with it.
    ///
    /// When validation is enabled (the default), `value` is validated
    /// against the encoder's schema — and against the subject's latest version
    /// under [`SchemaResolution::UseLatestVersion`] — before anything is
    /// written. With prefix placement (the default) the identifier is
    /// prepended and any schema-id header of `target`'s side is removed, so a
    /// header copied from an inbound record cannot win at decode time; with
    /// header placement the payload is unprefixed and that side's schema-id
    /// header is replaced. Pass `()` for a record without headers; see
    /// [`RecordHeaders`].
    ///
    /// # Errors
    ///
    /// - Configuration or registry errors from subject resolution.
    /// - Validation errors if validation is enabled and `value` is invalid.
    /// - Serialization errors from `serde_json`.
    /// - Header placement with `()` as the headers.
    pub async fn encode<T: Serialize + ?Sized>(
        &self,
        value: &T,
        topic: &str,
        target: EncodeTarget,
        headers: impl RecordHeaders,
    ) -> Result<Bytes> {
        check_headers(self.placement, &headers)?;
        let entry = self.resolve_subject(&self.subject(topic, target)?).await?;
        let raw = self.serialise(&entry, value)?;
        frame_record(target, self.placement, entry.key, None, raw, headers)
    }

    /// [`encode`](Self::encode), synchronously, from the subject cache only.
    ///
    /// Never calls the registry and never blocks: made for synchronous hooks
    /// such as a Kafka client's serializer.
    ///
    /// # Errors
    ///
    /// [`SchemaRegError::NotCached`] if the subject was never resolved — call
    /// [`prepare`](Self::prepare) first — or was invalidated or evicted since;
    /// otherwise as [`encode`](Self::encode).
    pub fn try_encode<T: Serialize + ?Sized>(
        &self,
        value: &T,
        topic: &str,
        target: EncodeTarget,
        headers: impl RecordHeaders,
    ) -> Result<Bytes> {
        let entry = self.cached_entry(self.subject(topic, target)?)?;
        let raw = self.serialise(&entry, value)?;
        frame_record(target, self.placement, entry.key, None, raw, headers)
    }
}

fn to_json_value<T: Serialize + ?Sized>(value: &T) -> Result<Value> {
    serde_json::to_value(value)
        .map_err(|e| SchemaRegError::wire_format(format!("failed to convert value to JSON: {e}")))
}

// ── JsonSchemaEncoderBuilder ──────────────────────────────────────────────

/// Builder for [`JsonSchemaEncoder`].
#[must_use = "a builder does nothing until `build` is called"]
pub struct JsonSchemaEncoderBuilder<C> {
    registry: Option<C>,
    schema: Option<String>,
    dependencies: Vec<(String, String)>,
    record_name: Option<String>,
    strategy: SubjectNameStrategy,
    references: Vec<SchemaReference>,
    validate_on_encode: bool,
    resolution: SchemaResolution,
    framing: Framing,
    placement: SchemaIdPlacement,
    contract: ContractPolicy,
    cache_capacity: usize,
}

impl<C: SchemaRegistryClient> JsonSchemaEncoderBuilder<C> {
    fn new() -> Self {
        Self {
            registry: None,
            schema: None,
            dependencies: Vec::new(),
            record_name: None,
            strategy: SubjectNameStrategy::TopicName,
            references: Vec::new(),
            validate_on_encode: true,
            resolution: SchemaResolution::default(),
            framing: Framing::default(),
            placement: SchemaIdPlacement::Prefix,
            contract: ContractPolicy::for_records(Records::Values),
            cache_capacity: DEFAULT_CACHE_CAPACITY,
        }
    }

    /// Choose how a subject resolves to an identifier
    /// (default: [`SchemaResolution::AutoRegister`]).
    pub fn resolution(mut self, resolution: SchemaResolution) -> Self {
        self.resolution = resolution;
        self
    }

    /// Choose the wire-format version (default: [`Framing::SchemaId`], v0).
    pub fn framing(mut self, framing: Framing) -> Self {
        self.framing = framing;
        self
    }

    /// Where the identifier travels (default: [`SchemaIdPlacement::Prefix`]).
    ///
    /// [`SchemaIdPlacement::Header`] writes it to `__key_schema_id` /
    /// `__value_schema_id` and leaves the payload unprefixed — the placement
    /// Confluent Platform 8 introduced. Confluent's own header serializer
    /// always writes a GUID, so pair it with [`Framing::SchemaGuid`] for
    /// interoperability.
    pub fn placement(mut self, placement: SchemaIdPlacement) -> Self {
        self.placement = placement;
        self
    }

    /// What to do with a schema whose data-contract rules apply on write
    /// (default: [`RulePolicy::Enforce`](crate::RulePolicy::Enforce)). See
    /// [`contract`](crate::contract).
    pub fn rule_policy(mut self, policy: crate::RulePolicy) -> Self {
        self.contract.rules = policy;
        self
    }

    /// A metadata property selecting the version under
    /// [`SchemaResolution::UseLatestWithMetadata`]; repeat for several.
    pub fn latest_metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.contract
            .latest_metadata
            .push((key.into(), value.into()));
        self
    }

    /// How long [`SchemaResolution::UseLatestVersion`] and
    /// [`UseLatestWithMetadata`](SchemaResolution::UseLatestWithMetadata) trust
    /// their last lookup (default:
    /// [`DEFAULT_LATEST_TTL`](crate::DEFAULT_LATEST_TTL), one minute). The
    /// first `encode` or `prepare` after that asks the registry again, and
    /// keeps the current version if it is unavailable. `Duration::MAX` never
    /// asks again. The other modes ignore this setting.
    pub fn latest_ttl(mut self, ttl: std::time::Duration) -> Self {
        self.contract.latest_ttl = ttl;
        self
    }

    /// Bound the `subject → schema ID` cache (default:
    /// [`DEFAULT_CACHE_CAPACITY`]). Values below 1 are clamped to 1.
    pub fn cache_capacity(mut self, capacity: usize) -> Self {
        self.cache_capacity = capacity;
        self
    }

    /// Set the schema registry client (required).
    pub fn registry(mut self, registry: C) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Set the JSON Schema string (required).
    ///
    /// The schema is compiled immediately in [`build`](Self::build) so syntax
    /// errors are surfaced at construction time, not at encode time.
    pub fn schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = Some(schema.into());
        self
    }

    /// Set an explicit record name for [`RecordName`] and [`TopicRecordName`]
    /// strategies (optional for [`TopicName`]).
    ///
    /// [`RecordName`]: crate::SubjectNameStrategy::RecordName
    /// [`TopicRecordName`]: crate::SubjectNameStrategy::TopicRecordName
    /// [`TopicName`]: crate::SubjectNameStrategy::TopicName
    pub fn record_name(mut self, name: impl Into<String>) -> Self {
        self.record_name = Some(name.into());
        self
    }

    /// Set the subject name strategy (default: [`TopicName`]).
    ///
    /// [`TopicName`]: crate::SubjectNameStrategy::TopicName
    pub fn strategy(mut self, strategy: SubjectNameStrategy) -> Self {
        self.strategy = strategy;
        self
    }

    /// Set schema references (default: empty).
    ///
    /// Needed when the JSON Schema `$ref`s a document registered under another
    /// subject. These are sent to the registry so it can resolve them
    /// server-side; pair them with [`dependencies`](Self::dependencies), which
    /// supplies the same documents for local compilation.
    pub fn references(mut self, references: Vec<SchemaReference>) -> Self {
        self.references = references;
        self
    }

    /// Supply the JSON of every schema this one `$ref`s, as `(name, schema)`
    /// pairs.
    ///
    /// A document with an external `$ref` cannot be compiled from
    /// [`schema`](Self::schema) alone, so validation on encode would fail at
    /// `build()` without this. `name` is the `$ref` string as it appears in the
    /// schema — the same value that goes in
    /// [`SchemaReference::name`](crate::SchemaReference::name).
    ///
    /// Order does not matter: unlike Avro, JSON Schema resolves by URI rather
    /// than by declaration order.
    ///
    /// ```rust,no_run
    /// # use schemreg::{JsonSchemaEncoder, SchemaReference, SchemaRegistryClient};
    /// # fn build<C: SchemaRegistryClient>(registry: C) -> schemreg::Result<()> {
    /// const ADDRESS: &str = r#"{"type":"object","properties":{"city":{"type":"string"}}}"#;
    /// const ORDER: &str = r#"{"type":"object","properties":{
    ///     "shipTo":{"$ref":"https://example.com/address.json"}}}"#;
    ///
    /// let encoder = JsonSchemaEncoder::builder()
    ///     .registry(registry)
    ///     .schema(ORDER)
    ///     .dependencies([("https://example.com/address.json", ADDRESS)])
    ///     .references(vec![SchemaReference::new(
    ///         "https://example.com/address.json", "address-value", 1i32,
    ///     )])
    ///     .build()?;
    /// # let _ = encoder;
    /// # Ok(())
    /// # }
    /// ```
    pub fn dependencies(
        mut self,
        schemas: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        self.dependencies = schemas
            .into_iter()
            .map(|(name, schema)| (name.into(), schema.into()))
            .collect();
        self
    }

    /// Enable or disable JSON Schema validation on encode (default: `true`).
    ///
    /// Disabling validation skips per-record checks. The local schema must
    /// still compile when the encoder is built.
    pub fn validate(mut self, validate: bool) -> Self {
        self.validate_on_encode = validate;
        self
    }

    /// Build the encoder.
    ///
    /// # Errors
    ///
    /// Returns a configuration error if `registry` or `schema` was not set,
    /// or if the schema string is not valid JSON Schema.
    pub fn build(self) -> Result<JsonSchemaEncoder<C>> {
        self.contract.validate(self.resolution)?;
        let refresh_age = self.contract.refresh_age(self.resolution);
        let registry = self
            .registry
            .ok_or_else(|| SchemaRegError::config("JsonSchemaEncoder: registry must be set"))?;
        let schema_str = self
            .schema
            .ok_or_else(|| SchemaRegError::config("JsonSchemaEncoder: schema must be set"))?;
        let validator =
            compile_schema_with_refs(&schema_str, reference_set_from_pairs(&self.dependencies)?)?;
        Ok(JsonSchemaEncoder {
            has_dependencies: !self.dependencies.is_empty(),
            registry,
            schema_str,
            validator,
            record_name: self.record_name,
            strategy: self.strategy,
            references: self.references,
            validate_on_encode: self.validate_on_encode,
            resolution: self.resolution,
            framing: self.framing,
            placement: self.placement,
            contract: self.contract,
            cache: InMemoryCache::new(
                Some(self.cache_capacity.max(1)),
                subject_resolution_cancelled,
            )
            .named("json.encoder.subject")
            .refresh_after(refresh_age),
        })
    }
}

// ── JsonSchemaDecoder ─────────────────────────────────────────────────────

/// Strips the Confluent wire-format header and deserialises the JSON payload.
///
/// On the first decode for each schema ID the decoder fetches the schema from
/// the registry and caches the compiled [`jsonschema::Validator`].
/// Subsequent decodes with the same schema ID are served entirely from the
/// in-memory cache.
///
/// # Validation
///
/// When built with `validate_on_decode(true)` (off by default — see note
/// below), every decoded value is validated against the registered schema.
/// This is useful for detecting schema drift in pipeline testing but adds
/// latency for every decode.
///
/// **Why off by default?**  Producers are assumed to have validated on encode.
/// Adding validation on every consumer decode doubles the validation overhead.
/// Enable it in integration test environments or for strict conformance
/// pipelines.
///
/// # Schema references
///
/// A schema whose `$ref` points at another subject is stored by the registry
/// exactly as written and is not compilable alone. When validation is enabled,
/// the decoder fetches the transitive closure of
/// [`Schema::references`](crate::Schema::references) and compiles the set
/// together. A diamond is fetched once per subject, and a cycle terminates
/// instead of recursing — a recursive `$ref` is legal JSON Schema, so it is
/// compiled rather than rejected. This happens once per schema identifier and
/// is cached alongside the validator.
///
/// # Serde support
///
/// [`decode`](Self::decode) deserializes into any type implementing
/// [`serde::Deserialize`], [`serde_json::Value`] included.
pub struct JsonSchemaDecoder<C> {
    registry: C,
    validate_on_decode: bool,
    schema_cache: InMemoryCache<SchemaKey, Writer>,
    rules: crate::RulePolicy,
}

impl<C> std::fmt::Debug for JsonSchemaDecoder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JsonSchemaDecoder")
            .field("validate_on_decode", &self.validate_on_decode)
            .field("cached_validators", &self.schema_cache.len())
            .finish_non_exhaustive()
    }
}

/// A writer schema that passed the rule policy, compiled if records are
/// validated against it.
struct Writer {
    validator: Option<Validator>,
    rules: CompiledRules,
}

impl Writer {
    fn read<T: DeserializeOwned>(&self, payload: &[u8]) -> Result<T> {
        if self.validator.is_none() && self.rules.is_empty() {
            return parse_json(payload);
        }
        let value: Value = parse_json(payload)?;
        if let Some(validator) = &self.validator {
            validate(validator, &value)?;
        }
        self.rules.check_json(&value)?;
        from_json_value(value)
    }
}

fn json_validator_lookup_cancelled(key: &SchemaKey) -> SchemaRegError {
    SchemaRegError::invalid_state(format!(
        "JSON Schema validator lookup cancelled before completion for schema {key}"
    ))
}

impl<C: SchemaRegistryClient> JsonSchemaDecoder<C> {
    /// A decoder with every default: no validation on decode, and a compiled
    /// validator cache bounded to [`DEFAULT_CACHE_CAPACITY`]. Use
    /// [`builder`](Self::builder) to change either.
    pub fn new(registry: C) -> Self {
        Self::with(registry, false, DEFAULT_CACHE_CAPACITY)
    }

    /// Create a builder for `JsonSchemaDecoder`.
    pub fn builder() -> JsonSchemaDecoderBuilder<C> {
        JsonSchemaDecoderBuilder {
            registry: None,
            validate: false,
            cache_capacity: DEFAULT_CACHE_CAPACITY,
            rules: crate::RulePolicy::Enforce,
        }
    }

    fn with(registry: C, validate_on_decode: bool, capacity: usize) -> Self {
        Self {
            registry,
            validate_on_decode,
            schema_cache: InMemoryCache::new(
                Some(capacity.max(1)),
                json_validator_lookup_cancelled,
            )
            .named("json.decoder.validator"),
            rules: crate::RulePolicy::Enforce,
        }
    }

    /// Number of compiled validators currently cached.
    pub fn cache_len(&self) -> usize {
        self.schema_cache.len()
    }

    /// Hit, miss, eviction and fill counters of the compiled-validator cache; see
    /// [`CacheStats`](crate::CacheStats).
    #[must_use]
    pub fn stats(&self) -> crate::CacheStats {
        self.schema_cache.stats()
    }

    /// Drop every cached compiled validator.
    pub fn clear_cache(&self) {
        self.schema_cache.clear();
    }

    /// Whether a record's writer schema matters to this decoder at all.
    fn needs_schema(&self) -> bool {
        self.validate_on_decode || self.rules == crate::RulePolicy::Enforce
    }

    async fn writer(&self, key: SchemaKey) -> Result<Arc<Writer>> {
        self.schema_cache
            .get_or_fetch(key, || async move {
                let registry_schema = self.registry.get_schema_by_key(key).await?;
                let rules = self
                    .rules
                    .prepare(&registry_schema, None, Direction::Read, Records::Values)
                    .await?;
                if registry_schema.schema_type != SchemaType::Json {
                    return Err(SchemaRegError::wire_format(format!(
                        "schema {key} is registered as {}, not JSON Schema; this record \
                         belongs to another decoder",
                        registry_schema.schema_type
                    )));
                }
                let validator = if self.validate_on_decode {
                    Some(writer_validator(&self.registry, &registry_schema).await?)
                } else {
                    None
                };
                Ok(Arc::new(Writer { validator, rules }))
            })
            .await
    }

    /// Fetch, resolve and compile the writer schema for `key` now, so that
    /// [`try_decode`](Self::try_decode) can validate records naming it.
    ///
    /// A no-op on a decoder that never needs a schema: no validation, and
    /// [`RulePolicy::Ignore`](crate::RulePolicy::Ignore).
    ///
    /// # Errors
    ///
    /// The registry's error if the schema or one of its references cannot be
    /// fetched, or a compile error if it is not a valid JSON Schema.
    #[tracing::instrument(name = "schemreg.prepare", level = "debug", skip_all, fields(schemreg.codec = "json"))]
    pub async fn prepare(&self, key: impl Into<SchemaKey>) -> Result<()> {
        if self.needs_schema() {
            self.writer(key.into()).await?;
        }
        Ok(())
    }

    /// Decode a JSON Schema record into `T` — any `DeserializeOwned` type,
    /// [`serde_json::Value`] included.
    ///
    /// Pass the record's bytes for prefix framing, or a [`WireRecord`] built
    /// with [`WireRecord::from_headers`] to honour a schema-id header first.
    /// The first record naming a schema fetches it, to refuse rules this crate
    /// cannot run and to compile the validator if validation is on. Without
    /// validation the payload is deserialized straight into `T`; with
    /// [`RulePolicy::Ignore`](crate::RulePolicy::Ignore) as well, the registry
    /// is never called.
    ///
    /// # Errors
    ///
    /// - Invalid framing (no prefix and no header, or truncated).
    /// - Registry lookup failure, or rules the policy refuses.
    /// - JSON parse failure, or a value that does not fit `T`.
    /// - Validation failure, with validation on.
    pub async fn decode<T: DeserializeOwned>(&self, record: impl Into<WireRecord>) -> Result<T> {
        let unframed = unframe(&record.into(), false)?;
        if !self.needs_schema() {
            return parse_json(&unframed.payload);
        }
        self.writer(unframed.key).await?.read(&unframed.payload)
    }

    /// [`decode`](Self::decode), synchronously, from the schema cache only.
    ///
    /// Never calls the registry and never blocks. A record naming a schema
    /// this decoder has not seen fails with [`SchemaRegError::NotCached`] — fall back to
    /// [`decode`](Self::decode), or [`prepare`](Self::prepare) the schemas you
    /// expect.
    ///
    /// # Errors
    ///
    /// [`SchemaRegError::NotCached`] on a cold schema; otherwise as
    /// [`decode`](Self::decode).
    pub fn try_decode<T: DeserializeOwned>(&self, record: impl Into<WireRecord>) -> Result<T> {
        let unframed = unframe(&record.into(), false)?;
        if !self.needs_schema() {
            return parse_json(&unframed.payload);
        }
        self.schema_cache
            .get(&unframed.key)
            .ok_or_else(|| SchemaRegError::schema_not_cached(unframed.key))?
            .read(&unframed.payload)
    }
}

// ── JsonSchemaDecoderBuilder ──────────────────────────────────────────────

/// Builder for [`JsonSchemaDecoder`]; only [`registry`](Self::registry) is
/// required, and `JsonSchemaDecoder::new(registry)` takes every default.
#[must_use = "a builder does nothing until `build` is called"]
pub struct JsonSchemaDecoderBuilder<C> {
    registry: Option<C>,
    validate: bool,
    cache_capacity: usize,
    rules: crate::RulePolicy,
}

impl<C: SchemaRegistryClient> JsonSchemaDecoderBuilder<C> {
    /// Set the registry client (required).
    pub fn registry(mut self, registry: C) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Validate every decoded value against its writer schema (default: off).
    ///
    /// The schema is fetched and compiled once per identifier.
    pub fn validate(mut self, validate: bool) -> Self {
        self.validate = validate;
        self
    }

    /// What to do with a writer schema whose data-contract rules apply on
    /// read (default: [`RulePolicy::Enforce`](crate::RulePolicy::Enforce)).
    ///
    /// With [`Ignore`](crate::RulePolicy::Ignore) and validation off, the
    /// decoder needs no schema and never calls the registry.
    pub fn rule_policy(mut self, policy: crate::RulePolicy) -> Self {
        self.rules = policy;
        self
    }

    /// Bound the compiled-validator cache (default:
    /// [`DEFAULT_CACHE_CAPACITY`]). Values below 1 are clamped to 1.
    pub fn cache_capacity(mut self, capacity: usize) -> Self {
        self.cache_capacity = capacity;
        self
    }

    /// Build the decoder.
    ///
    /// # Errors
    ///
    /// A configuration error if no registry was set.
    pub fn build(self) -> Result<JsonSchemaDecoder<C>> {
        let registry = self
            .registry
            .ok_or_else(|| SchemaRegError::config("JsonSchemaDecoder: registry must be set"))?;
        let mut decoder = JsonSchemaDecoder::with(registry, self.validate, self.cache_capacity);
        decoder.rules = self.rules;
        Ok(decoder)
    }
}

impl<C> std::fmt::Debug for JsonSchemaDecoderBuilder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JsonSchemaDecoderBuilder")
            .field("registry", &self.registry.is_some())
            .field("validate", &self.validate)
            .field("cache_capacity", &self.cache_capacity)
            .finish()
    }
}

fn parse_json<T: DeserializeOwned>(payload: &[u8]) -> Result<T> {
    serde_json::from_slice(payload)
        .map_err(|e| SchemaRegError::wire_format(format!("JSON deserialisation failed: {e}")))
}

fn from_json_value<T: DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|e| {
        SchemaRegError::wire_format(format!(
            "failed to deserialise JSON value into target type: {e}"
        ))
    })
}

impl<C> std::fmt::Debug for JsonSchemaEncoderBuilder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JsonSchemaEncoderBuilder")
            .field("registry", &self.registry.is_some())
            .field("schema_set", &self.schema.is_some())
            .field("dependencies", &self.dependencies.len())
            .field("record_name", &self.record_name)
            .field("strategy", &self.strategy)
            .field("references", &self.references.len())
            .field("validate_on_encode", &self.validate_on_encode)
            .field("resolution", &self.resolution)
            .field("framing", &self.framing)
            .finish()
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::{Arc as StdArc, Mutex as StdMutex};

    use serde::{Deserialize, Serialize};
    use serde_json::json;

    use crate::types::{Schema, SchemaType, SchemaVersion};

    // ── Mock registry ─────────────────────────────────────────────────────

    #[derive(Clone, Debug)]
    struct MockRegistry {
        inner: StdArc<MockRegistryInner>,
    }

    struct MockRegistryInner {
        schemas: StdMutex<HashMap<SchemaId, Schema>>,
        next_id: StdMutex<u32>,
    }

    impl std::fmt::Debug for MockRegistryInner {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("MockRegistryInner").finish_non_exhaustive()
        }
    }

    impl MockRegistry {
        fn new() -> Self {
            Self {
                inner: StdArc::new(MockRegistryInner {
                    schemas: StdMutex::new(HashMap::new()),
                    next_id: StdMutex::new(1),
                }),
            }
        }
    }

    impl SchemaRegistryClient for MockRegistry {
        async fn get_schema_by_id(&self, id: SchemaId) -> crate::error::Result<StdArc<Schema>> {
            self.inner
                .schemas
                .lock()
                .unwrap()
                .get(&id)
                .map(|s| StdArc::new(s.clone()))
                .ok_or_else(|| SchemaRegError::api(40403, format!("schema {id} not found")))
        }

        async fn get_latest_schema(&self, _subject: &str) -> crate::error::Result<StdArc<Schema>> {
            Err(SchemaRegError::not_supported("not implemented"))
        }

        async fn get_schema_by_version(
            &self,
            _subject: &str,
            _version: SchemaVersion,
        ) -> crate::error::Result<StdArc<Schema>> {
            Err(SchemaRegError::not_supported("not implemented"))
        }

        async fn register_schema(
            &self,
            _subject: &str,
            schema: &str,
            schema_type: SchemaType,
            _references: &[SchemaReference],
        ) -> crate::error::Result<SchemaId> {
            let mut next_id = self.inner.next_id.lock().unwrap();
            let id = SchemaId::from(*next_id);
            *next_id += 1;
            let schema_obj = Schema::new(id, schema_type, schema);
            self.inner.schemas.lock().unwrap().insert(id, schema_obj);
            Ok(id)
        }
    }

    // ── Schema fixture ────────────────────────────────────────────────────

    const ORDER_SCHEMA: &str = r#"{
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {
            "id":    { "type": "integer" },
            "item":  { "type": "string" },
            "price": { "type": "number" }
        },
        "required": ["id", "item", "price"],
        "additionalProperties": false
    }"#;

    // ── Encoder tests ─────────────────────────────────────────────────────

    #[tokio::test]
    async fn encode_valid_value() {
        let reg = MockRegistry::new();
        let enc = JsonSchemaEncoder::builder()
            .registry(reg)
            .schema(ORDER_SCHEMA)
            .build()
            .unwrap();

        let v = json!({"id": 1, "item": "Widget", "price": 9.99});
        let framed = enc
            .encode(&v, "orders", EncodeTarget::Value, ())
            .await
            .unwrap();

        // Confluent magic byte + 4-byte schema ID + JSON payload
        assert_eq!(framed[0], 0x00, "magic byte must be 0x00");
        assert!(framed.len() > 5, "framed must include payload");
    }

    #[tokio::test]
    async fn encode_invalid_value_rejected() {
        let reg = MockRegistry::new();
        let enc = JsonSchemaEncoder::builder()
            .registry(reg)
            .schema(ORDER_SCHEMA)
            .build()
            .unwrap();

        // Missing required field "item"
        let v = json!({"id": 1, "price": 9.99});
        let err = enc
            .encode(&v, "orders", EncodeTarget::Value, ())
            .await
            .unwrap_err();
        assert!(err.is_wire_format_error(), "should be a wire format error");
        assert!(
            err.to_string().contains("validation"),
            "should mention validation"
        );
    }

    #[tokio::test]
    async fn encode_no_validation() {
        let reg = MockRegistry::new();
        let enc = JsonSchemaEncoder::builder()
            .registry(reg)
            .schema(ORDER_SCHEMA)
            .validate(false)
            .build()
            .unwrap();

        // Invalid value — validation disabled so encode succeeds
        let v = json!({"id": "not-an-integer"});
        let framed = enc
            .encode(&v, "orders", EncodeTarget::Value, ())
            .await
            .unwrap();
        assert_eq!(framed[0], 0x00);
    }

    #[tokio::test]
    async fn encode_caches_schema_id() {
        let reg = MockRegistry::new();
        let enc = JsonSchemaEncoder::builder()
            .registry(reg)
            .schema(ORDER_SCHEMA)
            .build()
            .unwrap();

        let v = json!({"id": 1, "item": "A", "price": 1.0});

        let f1 = enc
            .encode(&v, "orders", EncodeTarget::Value, ())
            .await
            .unwrap();
        let f2 = enc
            .encode(&v, "orders", EncodeTarget::Value, ())
            .await
            .unwrap();

        // Schema IDs in the framed bytes must be identical (same bytes 1..5).
        assert_eq!(
            &f1[1..5],
            &f2[1..5],
            "schema ID must be cached across calls"
        );
    }

    #[tokio::test]
    async fn encode_key_and_value_subjects() {
        let reg = MockRegistry::new();
        let enc = JsonSchemaEncoder::builder()
            .registry(reg)
            .schema(ORDER_SCHEMA)
            .validate(false)
            .build()
            .unwrap();

        let v = json!({"id": 1, "item": "A", "price": 1.0});

        let fv = enc
            .encode(&v, "orders", EncodeTarget::Value, ())
            .await
            .unwrap();
        let fk = enc
            .encode(&v, "orders", EncodeTarget::Key, ())
            .await
            .unwrap();

        // Different subjects → different schema IDs registered → different IDs in wire frames.
        assert_ne!(
            &fv[1..5],
            &fk[1..5],
            "key and value must use different schema IDs"
        );
        assert!(enc.cached_schema_id("orders-value").is_some());
        assert!(enc.cached_schema_id("orders-key").is_some());
    }

    // ── encode_ser tests ──────────────────────────────────────────────────

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Order {
        id: i64,
        item: String,
        price: f64,
    }

    #[tokio::test]
    async fn encode_ser_roundtrip() {
        let reg = MockRegistry::new();
        let enc = JsonSchemaEncoder::builder()
            .registry(reg.clone())
            .schema(ORDER_SCHEMA)
            .build()
            .unwrap();
        let dec = JsonSchemaDecoder::new(reg);

        let original = Order {
            id: 42,
            item: "Gadget".into(),
            price: 19.99,
        };

        let framed = enc
            .encode(&original, "orders", EncodeTarget::Value, ())
            .await
            .unwrap();
        let decoded: Order = dec.decode(framed).await.unwrap();
        assert_eq!(original, decoded);
    }

    // ── Decoder tests ─────────────────────────────────────────────────────

    #[tokio::test]
    async fn decode_valid_payload() {
        let reg = MockRegistry::new();
        let enc = JsonSchemaEncoder::builder()
            .registry(reg.clone())
            .schema(ORDER_SCHEMA)
            .build()
            .unwrap();
        let dec = JsonSchemaDecoder::new(reg);

        let v = json!({"id": 7, "item": "Sprocket", "price": 3.50});
        let framed = enc
            .encode(&v, "orders", EncodeTarget::Value, ())
            .await
            .unwrap();

        let decoded: Value = dec.decode(framed).await.unwrap();
        assert_eq!(decoded, v);
    }

    #[tokio::test]
    async fn decode_with_validation_valid() {
        let reg = MockRegistry::new();
        let enc = JsonSchemaEncoder::builder()
            .registry(reg.clone())
            .schema(ORDER_SCHEMA)
            .validate(false) // let an invalid payload through
            .build()
            .unwrap();
        let dec = JsonSchemaDecoder::builder()
            .registry(reg)
            .validate(true)
            .build()
            .unwrap();

        // Encode without validation so we can test decoder-side validation.
        let valid = json!({"id": 1, "item": "Valid", "price": 1.0});
        let framed = enc
            .encode(&valid, "orders", EncodeTarget::Value, ())
            .await
            .unwrap();

        // Should pass decoder-side validation.
        let result = dec.decode::<Value>(framed).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn decode_with_validation_invalid() {
        let reg = MockRegistry::new();
        let enc = JsonSchemaEncoder::builder()
            .registry(reg.clone())
            .schema(ORDER_SCHEMA)
            .validate(false) // bypass encoder validation
            .build()
            .unwrap();
        let dec = JsonSchemaDecoder::builder()
            .registry(reg)
            .validate(true)
            .build()
            .unwrap();

        // Encode an invalid payload (missing "item" and "price").
        let invalid = json!({"id": 1});
        let framed = enc
            .encode(&invalid, "orders", EncodeTarget::Value, ())
            .await
            .unwrap();

        // Decoder with validation should reject it.
        let err = dec.decode::<Value>(framed).await.unwrap_err();
        assert!(err.is_wire_format_error());
    }

    #[tokio::test]
    async fn build_with_invalid_schema_returns_config_error() {
        let reg = MockRegistry::new();
        let result = JsonSchemaEncoder::builder()
            .registry(reg)
            .schema("not valid JSON")
            .build();
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.is_config_error(),
            "should be a config error, got: {err}"
        );
    }
}
