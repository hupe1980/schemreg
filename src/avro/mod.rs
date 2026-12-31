//! Avro serialization + Confluent wire-format framing in a single step.
//!
//! Provides [`AvroSchemaEncoder`] and [`AvroSchemaDecoder`] which combine
//! `apache-avro` serialisation/deserialisation with automatic schema
//! registration and Confluent 5-byte wire-format framing.  Both types cache
//! the parsed [`apache_avro::Schema`] in memory so repeated calls do not
//! re-parse the schema JSON.
//!
//! # Feature requirement
//!
//! This module is gated behind the **`avro`** Cargo feature.  Add to
//! `Cargo.toml`:
//!
//! ```toml
//! [dependencies]
//! schemreg = { version = "0.13", features = ["avro"] }
//! ```
//!
//! # Layered model
//!
//! ```text
//! ┌──────────────────────────────────────────────────────┐
//! │ AvroSchemaEncoder / AvroSchemaDecoder (this module)  │
//! │  • Avro serialise / deserialise (apache-avro)        │
//! │  • Register / look up schema in Confluent registry   │
//! │  • Wrap / strip Confluent 5-byte wire-format header  │
//! └──────────────────────────────────────────────────────┘
//! ```
//!
//! # Schema references
//!
//! A schema that names a type defined in another subject is stored by the
//! registry exactly as written, so it is not parseable on its own. Three
//! schemas can be in that position, and they take their definitions from three
//! different places:
//!
//! | Schema | Definitions come from |
//! |---|---|
//! | The encoder's schema | [`AvroSchemaEncoderBuilder::dependencies`] |
//! | The writer schema a decoder fetched | the registry, walked from `references` |
//! | A decoder's reader schema | [`AvroSchemaDecoderBuilder::reader_dependencies`] |
//!
//! Order does not matter in either list, and anything wrong with a set — a
//! type nothing defines, two definitions of one type, two schemas referencing
//! each other — is a `build()` error naming the type and the list that should
//! hold it.
//!
//! # Examples
//!
//! ## Round-trip with a mock registry
//!
//! ```rust,ignore
//! use apache_avro::types::Value;
//! use schemreg::avro::{AvroSchemaDecoder, AvroSchemaEncoder};
//! use schemreg::{CachedSchemaRegistry, ConfluentSchemaRegistry, EncodeTarget};
//!
//! let registry = CachedSchemaRegistry::new(
//!     ConfluentSchemaRegistry::builder()
//!         .url("http://localhost:8081")
//!         .build()?,
//! );
//!
//! // Encoder: registers the schema once, caches the ID.
//! let encoder = AvroSchemaEncoder::builder()
//!     .registry(registry.clone())
//!     .schema(r#"{"type":"record","name":"Order","namespace":"com.example","fields":[{"name":"id","type":"int"}]}"#)
//!     .build()?;
//!
//! #[derive(serde::Serialize, serde::Deserialize)]
//! struct Order { id: i32 }
//!
//! // `()`: this record has no other headers.
//! let framed = encoder.encode(&Order { id: 42 }, "orders", EncodeTarget::Value, ()).await?;
//!
//! // Decoder: fetches the schema by ID on first decode, caches it.
//! let decoder = AvroSchemaDecoder::new(registry);
//! let order: Order = decoder.decode(framed).await?;
//! // Or the generic form: `decoder.decode_value(framed).await?` → `Value`.
//! ```
//!
//! ## Decoding against a reader schema that has references
//!
//! ```rust,ignore
//! let decoder = AvroSchemaDecoder::builder()
//!     .registry(registry)
//!     .reader_schema(CUSTOMER)          // "address": "com.example.Address"
//!     .reader_dependencies([ADDRESS])   // the definition it needs
//!     .build()?;
//! ```

mod schema_set;

use std::sync::Arc;

/// The `apache-avro` version this module is built on, re-exported so that
/// [`Value`], `to_value` and the derive macros match
/// exactly — no separate, version-pinned dependency needed.
pub use apache_avro;

use apache_avro::Schema as AvroSchema;
use apache_avro::types::Value;
use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;

use self::schema_set::{MAX_REFERENCES, ResolvedAvroSchema, SchemaRole};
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

// ── Schema helpers ────────────────────────────────────────────────────────

/// Maximum depth the reference resolver will follow.
///
/// A registry can contain a reference cycle — nothing in the Confluent API
/// forbids `A → B → A` — and following one would recurse until the stack ran
/// out. Real schema graphs are a handful of levels deep at most.
const MAX_REFERENCE_DEPTH: usize = 32;

/// Depth-first fetch of every schema transitively referenced by `schema`.
///
/// Confluent stores a referencing schema exactly as written, so a record whose
/// field type is `com.example.Address` is *not* parseable on its own — the
/// referenced definition lives under another subject. Java's client resolves
/// this by fetching the dependency closure and handing the whole set to the
/// parser at once, and `apache-avro`'s `parse_str_with_list` accepts the same
/// shape. Without this, every schema using the `references` mechanism fails to
/// parse with a bare "unknown type" error.
///
/// Visited subjects are tracked so a diamond dependency is fetched once and a
/// cycle terminates instead of recursing forever.
async fn collect_reference_closure<C: SchemaRegistryClient>(
    registry: &C,
    references: &[SchemaReference],
    depth: usize,
    visited: &mut std::collections::HashSet<(String, i32)>,
    out: &mut Vec<String>,
) -> Result<()> {
    if references.is_empty() {
        return Ok(());
    }
    if depth >= MAX_REFERENCE_DEPTH {
        return Err(SchemaRegError::config(format!(
            "Avro schema references nest deeper than {MAX_REFERENCE_DEPTH} levels; \
             the registry likely contains a reference cycle"
        )));
    }

    for reference in references {
        let marker = (reference.subject.clone(), reference.version.as_i32());
        if !visited.insert(marker) {
            continue;
        }
        if out.len() >= MAX_REFERENCES {
            return Err(SchemaRegError::config(format!(
                "Avro schema pulls in more than {MAX_REFERENCES} referenced schemas"
            )));
        }

        let referenced = registry
            .get_schema_by_version(&reference.subject, reference.version)
            .await?;

        // Depth-first, so a dependency's own dependencies land in the set too.
        // The order they land in does not matter: `ResolvedAvroSchema` sorts
        // the set before the codec sees it.
        Box::pin(collect_reference_closure(
            registry,
            &referenced.references,
            depth + 1,
            visited,
            out,
        ))
        .await?;

        out.push(referenced.schema.to_string());
    }
    Ok(())
}

// ── AvroSchemaEncoder ─────────────────────────────────────────────────────

/// Cached subject-resolution entry.
struct EncoderEntry {
    key: SchemaKey,
    /// The encoder's own schema, which values are checked against.
    avro_schema: Arc<ResolvedAvroSchema>,
    /// The schema `key` names, when it writes different bytes than
    /// `avro_schema` — only under [`SchemaResolution::UseLatestVersion`].
    framed_schema: Option<Arc<ResolvedAvroSchema>>,
    rules: CompiledRules,
}

impl EncoderEntry {
    /// Serialise `value` and run the schema's rules on what was written.
    fn write(&self, value: Value) -> Result<Vec<u8>> {
        let raw = self.serialize(value)?;
        if !self.rules.is_empty() {
            let written = self.framed_schema.as_ref().unwrap_or(&self.avro_schema);
            self.rules.check_avro(&written.deserialize(&raw, None)?)?;
        }
        Ok(raw)
    }

    /// Serialise with exactly the schema the frame names.
    ///
    /// When that is a newer version, the value is first written with the
    /// encoder's schema and read back through Avro schema resolution, so added
    /// fields take their defaults and promotions follow the specification.
    fn serialize(&self, value: Value) -> Result<Vec<u8>> {
        let local = self.avro_schema.serialize(value)?;
        let Some(framed) = &self.framed_schema else {
            return Ok(local);
        };
        let resolved = self
            .avro_schema
            .deserialize(&local, Some(framed))
            .map_err(|e| {
                SchemaRegError::wire_format(format!(
                    "the value cannot be written with schema {}, the subject's latest \
                     version: {e}",
                    self.key
                ))
            })?;
        framed.serialize(resolved)
    }
}

/// Serialises [`apache_avro::types::Value`] (or any `serde::Serialize` type) to
/// Confluent-framed Avro bytes.
///
/// On the first call for a given subject, the encoder registers the Avro schema
/// with the registry, caches the assigned schema ID, and caches the parsed
/// [`apache_avro::Schema`].  Subsequent encodes hit only a bounded in-memory
/// cache; concurrent first-encodes for one subject coalesce behind a single
/// registration.
///
/// # Subject name resolution
///
/// The subject is derived from `topic` and `is_key` according to the
/// configured [`SubjectNameStrategy`].  For [`RecordName`] and
/// [`TopicRecordName`] strategies, the record name is extracted automatically
/// from the `"name"` / `"namespace"` fields of the Avro schema — no need to
/// pass it separately.
///
/// [`RecordName`]: crate::SubjectNameStrategy::RecordName
/// [`TopicRecordName`]: crate::SubjectNameStrategy::TopicRecordName
pub struct AvroSchemaEncoder<C> {
    registry: C,
    schema_str: String,
    avro_schema: Arc<ResolvedAvroSchema>,
    /// Fully-qualified record name extracted from the schema at build time.
    schema_fullname: Option<String>,
    strategy: SubjectNameStrategy,
    references: Vec<SchemaReference>,
    resolution: SchemaResolution,
    framing: Framing,
    placement: SchemaIdPlacement,
    contract: ContractPolicy,
    /// Bounded, coalescing `subject → (identifier, parsed schema)` cache.
    cache: InMemoryCache<String, EncoderEntry>,
}

impl<C: SchemaRegistryClient> AvroSchemaEncoder<C> {
    /// Create a builder for `AvroSchemaEncoder`.
    pub fn builder() -> AvroSchemaEncoderBuilder<C> {
        AvroSchemaEncoderBuilder::new()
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
                    SchemaType::Avro,
                    &self.references,
                    &self.contract,
                )
                .await?;
                let framed_schema = match resolved.latest {
                    Some(latest) => self.parse_latest(&latest).await?,
                    None => None,
                };
                let written = framed_schema.as_ref().unwrap_or(&self.avro_schema);
                resolved.rules.check_avro_schema(written.all())?;
                Ok(Arc::new(EncoderEntry {
                    key: resolved.key,
                    avro_schema: Arc::clone(&self.avro_schema),
                    framed_schema,
                    rules: resolved.rules,
                }))
            })
            .await
    }

    /// Parse the subject's latest schema with its reference closure; `None`
    /// when it writes the same bytes as the encoder's own schema.
    async fn parse_latest(
        &self,
        latest: &crate::types::Schema,
    ) -> Result<Option<Arc<ResolvedAvroSchema>>> {
        if latest.schema_type != SchemaType::Avro {
            return Err(SchemaRegError::config(format!(
                "the latest version of subject '{}' is a {} schema, not Avro",
                latest.subject.as_deref().unwrap_or("?"),
                latest.schema_type
            )));
        }
        let mut deps = Vec::new();
        let mut visited = std::collections::HashSet::new();
        collect_reference_closure(
            &self.registry,
            &latest.references,
            0,
            &mut visited,
            &mut deps,
        )
        .await?;
        let parsed = ResolvedAvroSchema::parse(&latest.schema, &deps, SchemaRole::WriterRegistry)?;
        Ok((!parsed.same_canonical_form(&self.avro_schema)).then(|| Arc::new(parsed)))
    }

    /// The subject `topic` and `target` map to under the configured strategy.
    fn subject(&self, topic: &str, target: EncodeTarget) -> Result<String> {
        self.strategy
            .subject_name(topic, self.schema_fullname.as_deref(), target)
    }

    /// The cached entry for `subject`, without ever resolving it.
    fn cached_entry(&self, subject: String) -> Result<Arc<EncoderEntry>> {
        self.cache
            .get(&subject)
            .ok_or_else(|| SchemaRegError::subject_not_prepared(subject))
    }

    /// Return the cached identifier for `subject`, if it has been resolved.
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
    /// As [`encode`](Self::encode), minus serialisation.
    #[tracing::instrument(name = "schemreg.prepare", level = "debug", skip_all, fields(schemreg.codec = "avro", schemreg.target = %target))]
    pub async fn prepare(&self, topic: &str, target: EncodeTarget) -> Result<SchemaKey> {
        let subject = self.subject(topic, target)?;
        Ok(self.resolve_subject(&subject).await?.key)
    }

    /// Serialize `value` to Avro, frame it with the subject's identifier, and
    /// bring the record's `headers` in line with it.
    ///
    /// The first call for a subject resolves it — registering the schema by
    /// default — and every later one is served from the subject cache. With
    /// prefix placement (the default) the identifier is prepended and any
    /// schema-id header of `target`'s side is removed, so a header copied from
    /// an inbound record cannot win at decode time; with header placement the
    /// payload is unprefixed and that side's schema-id header is replaced.
    /// Pass `()` for a record without headers; see [`RecordHeaders`].
    ///
    /// For an [`apache_avro::types::Value`], which does not implement
    /// `Serialize`, use [`encode_value`](Self::encode_value).
    ///
    /// # Errors
    ///
    /// - The subject cannot be resolved (registry or configuration error).
    /// - `value` does not conform to the schema.
    /// - Header placement with `()` as the headers.
    pub async fn encode<T: Serialize + ?Sized>(
        &self,
        value: &T,
        topic: &str,
        target: EncodeTarget,
        headers: impl RecordHeaders,
    ) -> Result<Bytes> {
        let value = to_avro_value(value)?;
        self.encode_value(value, topic, target, headers).await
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
        self.try_encode_value(to_avro_value(value)?, topic, target, headers)
    }

    /// [`encode`](Self::encode) for an [`apache_avro::types::Value`].
    ///
    /// # Errors
    ///
    /// As [`encode`](Self::encode).
    pub async fn encode_value(
        &self,
        value: Value,
        topic: &str,
        target: EncodeTarget,
        headers: impl RecordHeaders,
    ) -> Result<Bytes> {
        check_headers(self.placement, &headers)?;
        let entry = self.resolve_subject(&self.subject(topic, target)?).await?;
        self.frame(&entry, value, target, headers)
    }

    /// [`encode_value`](Self::encode_value), synchronously, from the subject
    /// cache only.
    ///
    /// # Errors
    ///
    /// As [`try_encode`](Self::try_encode).
    pub fn try_encode_value(
        &self,
        value: Value,
        topic: &str,
        target: EncodeTarget,
        headers: impl RecordHeaders,
    ) -> Result<Bytes> {
        let entry = self.cached_entry(self.subject(topic, target)?)?;
        self.frame(&entry, value, target, headers)
    }

    fn frame(
        &self,
        entry: &EncoderEntry,
        value: Value,
        target: EncodeTarget,
        headers: impl RecordHeaders,
    ) -> Result<Bytes> {
        let raw = entry.write(value)?;
        frame_record(target, self.placement, entry.key, None, raw, headers)
    }
}

fn to_avro_value<T: Serialize + ?Sized>(value: &T) -> Result<Value> {
    apache_avro::to_value(value)
        .map_err(|e| SchemaRegError::wire_format(format!("failed to convert value to Avro: {e}")))
}

// ── AvroSchemaEncoderBuilder ──────────────────────────────────────────────

/// Builder for [`AvroSchemaEncoder`].
#[must_use = "a builder does nothing until `build` is called"]
pub struct AvroSchemaEncoderBuilder<C> {
    registry: Option<C>,
    schema: Option<String>,
    dependencies: Vec<String>,
    strategy: SubjectNameStrategy,
    references: Vec<SchemaReference>,
    resolution: SchemaResolution,
    framing: Framing,
    placement: SchemaIdPlacement,
    contract: ContractPolicy,
    cache_capacity: usize,
}

impl<C: SchemaRegistryClient> AvroSchemaEncoderBuilder<C> {
    fn new() -> Self {
        Self {
            registry: None,
            schema: None,
            dependencies: Vec::new(),
            strategy: SubjectNameStrategy::TopicName,
            references: Vec::new(),
            resolution: SchemaResolution::default(),
            framing: Framing::default(),
            placement: SchemaIdPlacement::Prefix,
            contract: ContractPolicy::for_records(Records::Values),
            cache_capacity: DEFAULT_CACHE_CAPACITY,
        }
    }

    /// Choose how a subject resolves to an identifier
    /// (default: [`SchemaResolution::AutoRegister`]).
    ///
    /// The default writes to the registry on the first encode for each subject.
    /// Set [`SchemaResolution::LookupOnly`] wherever schemas are owned by CI or
    /// a migration step.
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

    /// Set the Avro schema JSON string (required).
    ///
    /// The string is parsed immediately in [`build`](Self::build) so any
    /// syntax error is surfaced at construction time, not at encode time.
    pub fn schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = Some(schema.into());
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
    /// Needed when the Avro schema names types defined in other registered
    /// schemas. These are sent to the registry so it can resolve the schema
    /// server-side; pair them with [`dependencies`](Self::dependencies), which
    /// supplies the same definitions for local parsing.
    pub fn references(mut self, references: Vec<SchemaReference>) -> Self {
        self.references = references;
        self
    }

    /// Supply the JSON of every schema this one references.
    ///
    /// A schema that names an externally defined type is not parseable on its
    /// own, so an encoder for it cannot be built from [`schema`](Self::schema)
    /// alone. Registering it works — the registry resolves
    /// [`references`](Self::references) server-side — but serialising a value
    /// locally needs the definitions in hand.
    ///
    /// **Order does not matter**, and a definition supplied twice is fine as
    /// long as the copies agree. The set must be *complete*, though — a
    /// dependency's own dependencies belong in it too. Anything missing,
    /// contradictory, or circular is an error here, naming the type it could
    /// not resolve.
    ///
    /// A reference must name a type another schema defines at its **top
    /// level**; one defined only inside another schema is rejected, because
    /// Avro resolves such a name inconsistently.
    ///
    /// ```rust,no_run
    /// # use schemreg::{AvroSchemaEncoder, SchemaReference, SchemaRegistryClient};
    /// # fn build<C: SchemaRegistryClient>(registry: C) -> schemreg::Result<()> {
    /// const ADDRESS: &str = r#"{"type":"record","name":"Address","namespace":"com.example",
    ///     "fields":[{"name":"city","type":"string"}]}"#;
    /// const ORDER: &str = r#"{"type":"record","name":"Order","namespace":"com.example",
    ///     "fields":[{"name":"shipTo","type":"com.example.Address"}]}"#;
    ///
    /// let encoder = AvroSchemaEncoder::builder()
    ///     .registry(registry)
    ///     .schema(ORDER)
    ///     .dependencies([ADDRESS])       // in any order
    ///     .references(vec![SchemaReference::new(
    ///         "com.example.Address", "address-value", 1i32,
    ///     )])
    ///     .build()?;
    /// # let _ = encoder;
    /// # Ok(())
    /// # }
    /// ```
    pub fn dependencies(mut self, schemas: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.dependencies = schemas.into_iter().map(Into::into).collect();
        self
    }

    /// Build the encoder.
    ///
    /// # Errors
    ///
    /// Returns a configuration error if `registry` or `schema` was not set,
    /// or if the schema string is not valid Avro JSON.
    pub fn build(self) -> Result<AvroSchemaEncoder<C>> {
        self.contract.validate(self.resolution)?;
        let refresh_age = self.contract.refresh_age(self.resolution);
        let registry = self
            .registry
            .ok_or_else(|| SchemaRegError::config("AvroSchemaEncoder: registry must be set"))?;
        let schema_str = self
            .schema
            .ok_or_else(|| SchemaRegError::config("AvroSchemaEncoder: schema must be set"))?;
        let avro_schema =
            ResolvedAvroSchema::parse(&schema_str, &self.dependencies, SchemaRole::WriterLocal)?;
        let fullname = avro_schema.fullname();
        Ok(AvroSchemaEncoder {
            registry,
            schema_str,
            avro_schema: Arc::new(avro_schema),
            schema_fullname: fullname,
            strategy: self.strategy,
            references: self.references,
            resolution: self.resolution,
            framing: self.framing,
            placement: self.placement,
            contract: self.contract,
            cache: InMemoryCache::new(
                Some(self.cache_capacity.max(1)),
                subject_resolution_cancelled,
            )
            .named("avro.encoder.subject")
            .refresh_after(refresh_age),
        })
    }
}

// ── AvroSchemaDecoder ─────────────────────────────────────────────────────

/// Strips the Confluent wire-format header and deserialises the Avro payload
/// into an [`apache_avro::types::Value`].
///
/// On the first decode for each schema ID the decoder fetches the schema from
/// the registry and caches the parsed [`apache_avro::Schema`].  Subsequent
/// decodes with the same schema ID are served entirely from the in-memory cache.
///
/// # Cache behaviour
///
/// The parsed-schema cache is **bounded** (default
/// [`DEFAULT_CACHE_CAPACITY`]) and **coalescing**: when N tasks
/// decode messages carrying a schema ID that is not yet cached, exactly one
/// registry lookup and one schema parse happen; the rest wait for the result.
/// Use [`builder`](Self::builder) to resize it.
///
/// # Schema evolution
///
/// By default the payload is decoded with the **writer** schema, which is what
/// the wire header identifies. Supply a **reader** schema with
/// [`AvroSchemaDecoderBuilder::reader_schema`] to get Avro's full schema
/// resolution — defaulted fields, dropped fields, promoted numeric types —
/// matching the behaviour of the Confluent Java `SpecificAvroDeserializer`.
///
/// # Schema references
///
/// The writer schema's closure is fetched from the registry automatically. A
/// reader schema naming externally defined types takes its definitions from
/// [`AvroSchemaDecoderBuilder::reader_dependencies`].
///
/// # Serde support
///
/// [`decode`](Self::decode) deserializes into any type implementing
/// [`serde::Deserialize`]; [`decode_value`](Self::decode_value) returns the
/// generic [`Value`].
pub struct AvroSchemaDecoder<C> {
    registry: C,
    /// Reader schema and its dependencies, when schema resolution is wanted.
    reader_schema: Option<Arc<ResolvedAvroSchema>>,
    schema_cache: InMemoryCache<SchemaKey, Writer>,
    rules: crate::RulePolicy,
}

impl<C> std::fmt::Debug for AvroSchemaDecoder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AvroSchemaDecoder")
            .field("has_reader_schema", &self.reader_schema.is_some())
            .field("cached_schemas", &self.schema_cache.len())
            .finish_non_exhaustive()
    }
}

/// A writer schema and the rules to run on what it wrote.
struct Writer {
    schema: ResolvedAvroSchema,
    rules: CompiledRules,
}

impl Writer {
    /// Rules name the writer's fields, so they run before schema resolution.
    fn read(&self, payload: &[u8], reader: Option<&ResolvedAvroSchema>) -> Result<Value> {
        if !self.rules.is_empty() {
            let written = self.schema.deserialize(payload, None)?;
            self.rules.check_avro(&written)?;
            if reader.is_none() {
                return Ok(written);
            }
        }
        self.schema.deserialize(payload, reader)
    }
}

fn avro_schema_lookup_cancelled(key: &SchemaKey) -> SchemaRegError {
    SchemaRegError::invalid_state(format!(
        "Avro schema lookup cancelled before completion for schema {key}"
    ))
}

impl<C: SchemaRegistryClient> AvroSchemaDecoder<C> {
    /// Create a decoder that decodes with the writer schema the wire header
    /// names, with the default cache bound.
    ///
    /// Reach for [`builder`](Self::builder) to configure a reader schema or
    /// resize the cache.
    pub fn new(registry: C) -> Self {
        Self {
            registry,
            reader_schema: None,
            schema_cache: InMemoryCache::new(
                Some(DEFAULT_CACHE_CAPACITY),
                avro_schema_lookup_cancelled,
            )
            .named("avro.decoder.schema"),
            rules: crate::RulePolicy::Enforce,
        }
    }

    /// Create a builder for `AvroSchemaDecoder`.
    pub fn builder() -> AvroSchemaDecoderBuilder<C> {
        AvroSchemaDecoderBuilder::new()
    }

    /// Whether a reader schema is configured.
    #[must_use]
    pub fn has_reader_schema(&self) -> bool {
        self.reader_schema.is_some()
    }

    /// Number of parsed writer schemas currently cached.
    pub fn cache_len(&self) -> usize {
        self.schema_cache.len()
    }

    /// Hit, miss, eviction and fill counters of the writer-schema cache; see
    /// [`CacheStats`](crate::CacheStats).
    #[must_use]
    pub fn stats(&self) -> crate::CacheStats {
        self.schema_cache.stats()
    }

    /// Drop every cached parsed schema.
    pub fn clear_cache(&self) {
        self.schema_cache.clear();
    }

    /// Fetch and parse the writer schema for `key`, resolving any referenced
    /// schemas it depends on.
    async fn writer(&self, key: SchemaKey) -> Result<Arc<Writer>> {
        self.schema_cache
            .get_or_fetch(key, || async move {
                let registry_schema = self.registry.get_schema_by_key(key).await?;
                let rules = self
                    .rules
                    .prepare(&registry_schema, None, Direction::Read, Records::Values)
                    .await?;
                if registry_schema.schema_type != SchemaType::Avro {
                    return Err(SchemaRegError::wire_format(format!(
                        "schema {key} is registered as {}, not Avro; this record \
                         belongs to another decoder",
                        registry_schema.schema_type
                    )));
                }
                let mut deps = Vec::new();
                let mut visited = std::collections::HashSet::new();
                collect_reference_closure(
                    &self.registry,
                    &registry_schema.references,
                    0,
                    &mut visited,
                    &mut deps,
                )
                .await?;
                let schema = ResolvedAvroSchema::parse(
                    &registry_schema.schema,
                    &deps,
                    SchemaRole::WriterRegistry,
                )?;
                rules.check_avro_schema(schema.all())?;
                Ok(Arc::new(Writer { schema, rules }))
            })
            .await
    }

    /// Fetch, resolve and cache the writer schema for `key` now, so that
    /// [`try_decode`](Self::try_decode) can decode records naming it.
    ///
    /// # Errors
    ///
    /// The registry's error if the schema or one of its references cannot be
    /// fetched, or a parse error if it is not valid Avro.
    #[tracing::instrument(name = "schemreg.prepare", level = "debug", skip_all, fields(schemreg.codec = "avro"))]
    pub async fn prepare(&self, key: impl Into<SchemaKey>) -> Result<()> {
        self.writer(key.into()).await.map(drop)
    }

    /// Decode an Avro record into `T`.
    ///
    /// Pass the record's bytes for prefix framing, or a [`WireRecord`] built
    /// with [`WireRecord::from_headers`] to honour a schema-id header first —
    /// the order Confluent's deserializers use. The first record naming a
    /// schema fetches it, with its references; later ones are served from the
    /// cache. [`decode_value`](Self::decode_value) returns the generic
    /// [`Value`] instead.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The framing is invalid (no prefix and no header, or truncated).
    /// - The schema registry lookup fails.
    /// - The Avro bytes do not conform to the schema.
    /// - A reader schema is configured and the writer schema cannot be resolved to it.
    /// - The decoded value cannot be mapped to `T`.
    pub async fn decode<T: DeserializeOwned>(&self, record: impl Into<WireRecord>) -> Result<T> {
        from_avro_value(&self.decode_value(record).await?)
    }

    /// [`decode`](Self::decode), synchronously, from the schema cache only.
    ///
    /// Never calls the registry and never blocks. A record naming a schema
    /// this decoder has not seen fails with [`SchemaRegError::NotCached`]; fall
    /// back to [`decode`](Self::decode) for it, or [`prepare`](Self::prepare)
    /// the schemas you expect.
    ///
    /// # Errors
    ///
    /// [`SchemaRegError::NotCached`] on a cold schema; otherwise as
    /// [`decode`](Self::decode).
    pub fn try_decode<T: DeserializeOwned>(&self, record: impl Into<WireRecord>) -> Result<T> {
        from_avro_value(&self.try_decode_value(record)?)
    }

    /// [`decode`](Self::decode) to a generic Avro [`Value`].
    ///
    /// # Errors
    ///
    /// As [`decode`](Self::decode), minus the mapping to `T`.
    pub async fn decode_value(&self, record: impl Into<WireRecord>) -> Result<Value> {
        let unframed = unframe(&record.into(), false)?;
        let writer = self.writer(unframed.key).await?;
        writer.read(&unframed.payload, self.reader_schema.as_deref())
    }

    /// [`decode_value`](Self::decode_value), synchronously, from the schema
    /// cache only.
    ///
    /// # Errors
    ///
    /// As [`try_decode`](Self::try_decode).
    pub fn try_decode_value(&self, record: impl Into<WireRecord>) -> Result<Value> {
        let unframed = unframe(&record.into(), false)?;
        let writer = self
            .schema_cache
            .get(&unframed.key)
            .ok_or_else(|| SchemaRegError::schema_not_cached(unframed.key))?;
        writer.read(&unframed.payload, self.reader_schema.as_deref())
    }
}

fn from_avro_value<T: DeserializeOwned>(value: &Value) -> Result<T> {
    apache_avro::from_value::<T>(value).map_err(|e| {
        SchemaRegError::wire_format(format!(
            "failed to deserialize Avro value into target type: {e}"
        ))
    })
}

// ── AvroSchemaDecoderBuilder ──────────────────────────────────────────────

/// Builder for [`AvroSchemaDecoder`].
///
/// Only [`registry`](Self::registry) is required — everything else has a
/// working default, and `AvroSchemaDecoder::new(registry)` is the shorthand for
/// taking all of them.
///
/// ```rust,no_run
/// # use schemreg::{AvroSchemaDecoder, SchemaRegistryClient};
/// # fn build<C: SchemaRegistryClient>(registry: C) -> schemreg::Result<()> {
/// const ADDRESS: &str = r#"{"type":"record","name":"Address","namespace":"com.example",
///     "fields":[{"name":"city","type":"string"}]}"#;
/// const CUSTOMER: &str = r#"{"type":"record","name":"Customer","namespace":"com.example",
///     "fields":[{"name":"name","type":"string"},
///               {"name":"address","type":"com.example.Address"}]}"#;
///
/// let decoder = AvroSchemaDecoder::builder()
///     .registry(registry)
///     .reader_schema(CUSTOMER)
///     .reader_dependencies([ADDRESS])
///     .build()?;
/// # let _ = decoder;
/// # Ok(())
/// # }
/// ```
#[must_use = "a builder does nothing until `build` is called"]
pub struct AvroSchemaDecoderBuilder<C> {
    registry: Option<C>,
    reader_schema: Option<ReaderSchemaInput>,
    reader_dependencies: ReaderDependencies,
    cache_capacity: usize,
    rules: crate::RulePolicy,
}

/// A reader schema as the caller supplied it: JSON, or already parsed.
enum ReaderSchemaInput {
    Json(String),
    Parsed(Box<AvroSchema>),
}

/// Definitions backing the reader schema's references, in whichever form the
/// reader schema itself was given.
enum ReaderDependencies {
    Json(Vec<String>),
    Parsed(Vec<AvroSchema>),
}

impl Default for ReaderDependencies {
    fn default() -> Self {
        Self::Json(Vec::new())
    }
}

impl ReaderDependencies {
    fn is_empty(&self) -> bool {
        match self {
            Self::Json(deps) => deps.is_empty(),
            Self::Parsed(deps) => deps.is_empty(),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Json(deps) => deps.len(),
            Self::Parsed(deps) => deps.len(),
        }
    }
}

impl<C: SchemaRegistryClient> AvroSchemaDecoderBuilder<C> {
    fn new() -> Self {
        Self {
            registry: None,
            reader_schema: None,
            reader_dependencies: ReaderDependencies::default(),
            cache_capacity: DEFAULT_CACHE_CAPACITY,
            rules: crate::RulePolicy::Enforce,
        }
    }

    /// What to do with a writer schema whose data-contract rules apply on
    /// read (default: [`RulePolicy::Enforce`](crate::RulePolicy::Enforce)).
    pub fn rule_policy(mut self, policy: crate::RulePolicy) -> Self {
        self.rules = policy;
        self
    }

    /// Set the schema registry client (required).
    pub fn registry(mut self, registry: C) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Decode against an explicit **reader** schema, enabling Avro schema
    /// resolution between the writer schema the wire header names and the
    /// schema this consumer was written against.
    ///
    /// Without one, the payload is decoded structurally as the writer schema.
    /// With one, Avro applies its resolution rules: defaults are filled in,
    /// unknown fields are dropped, numeric types are promoted.
    ///
    /// If the schema names types defined elsewhere, pair this with
    /// [`reader_dependencies`](Self::reader_dependencies).
    pub fn reader_schema(mut self, schema: impl Into<String>) -> Self {
        self.reader_schema = Some(ReaderSchemaInput::Json(schema.into()));
        self
    }

    /// Supply the JSON of every schema the reader schema references.
    ///
    /// A writer schema's references come from the registry, which stores them
    /// alongside it. A reader schema is local and the registry has never seen
    /// it, so its definitions have to come from here.
    ///
    /// Order does not matter, and a definition supplied twice is fine as long
    /// as the copies agree.
    pub fn reader_dependencies(
        mut self,
        schemas: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.reader_dependencies =
            ReaderDependencies::Json(schemas.into_iter().map(Into::into).collect());
        self
    }

    /// Set an already-parsed reader schema — what `MyRecord::get_schema()`
    /// returns under `#[derive(AvroSchema)]` — skipping the JSON round-trip.
    ///
    /// Pair with
    /// [`reader_dependencies_parsed`](Self::reader_dependencies_parsed) when it
    /// carries unresolved references.
    ///
    /// There is no encoder counterpart on purpose: an encoder sends its schema
    /// to the registry as text, and re-serialising a parsed schema would
    /// register something subtly different from what the author wrote.
    pub fn reader_schema_parsed(mut self, schema: AvroSchema) -> Self {
        self.reader_schema = Some(ReaderSchemaInput::Parsed(Box::new(schema)));
        self
    }

    /// Supply already-parsed definitions for the reader schema's references.
    ///
    /// As [`reader_dependencies`](Self::reader_dependencies). Duplicates
    /// compare by Avro's parsing canonical form, so docs and attributes do not
    /// make two copies of one schema differ.
    pub fn reader_dependencies_parsed(
        mut self,
        schemas: impl IntoIterator<Item = AvroSchema>,
    ) -> Self {
        self.reader_dependencies = ReaderDependencies::Parsed(schemas.into_iter().collect());
        self
    }

    /// Bound the parsed-writer-schema cache (default:
    /// [`DEFAULT_CACHE_CAPACITY`]).
    ///
    /// The oldest entry is evicted once the bound is reached. Values below 1
    /// are clamped to 1.
    pub fn cache_capacity(mut self, capacity: usize) -> Self {
        self.cache_capacity = capacity;
        self
    }

    /// Build the decoder.
    ///
    /// # Errors
    ///
    /// Returns a configuration error if `registry` was not set, if the reader
    /// schema is not valid Avro, if it references a type nothing supplied, or
    /// if the supplied definitions contradict each other.
    pub fn build(self) -> Result<AvroSchemaDecoder<C>> {
        let registry = self
            .registry
            .ok_or_else(|| SchemaRegError::config("AvroSchemaDecoder: registry must be set"))?;

        let reader_schema = match (self.reader_schema, self.reader_dependencies) {
            (Some(ReaderSchemaInput::Json(schema)), ReaderDependencies::Json(deps)) => Some(
                ResolvedAvroSchema::parse(&schema, &deps, SchemaRole::Reader)?,
            ),
            (Some(ReaderSchemaInput::Parsed(schema)), ReaderDependencies::Parsed(deps)) => Some(
                ResolvedAvroSchema::from_parsed(*schema, deps, SchemaRole::Reader)?,
            ),
            // Mixed forms: the dependencies were set in the other
            // representation from the schema. Nothing sensible to resolve
            // against, and silently ignoring them would decode wrongly.
            (Some(ReaderSchemaInput::Json(schema)), ReaderDependencies::Parsed(deps)) => {
                if !deps.is_empty() {
                    return Err(mixed_reader_forms("reader_dependencies_parsed"));
                }
                Some(ResolvedAvroSchema::parse(&schema, &[], SchemaRole::Reader)?)
            }
            (Some(ReaderSchemaInput::Parsed(schema)), ReaderDependencies::Json(deps)) => {
                if !deps.is_empty() {
                    return Err(mixed_reader_forms("reader_dependencies"));
                }
                Some(ResolvedAvroSchema::from_parsed(
                    *schema,
                    Vec::new(),
                    SchemaRole::Reader,
                )?)
            }
            (None, deps) if !deps.is_empty() => {
                return Err(SchemaRegError::config(
                    "AvroSchemaDecoder: reader dependencies were supplied without a \
                     reader schema; they resolve that schema's references and do \
                     nothing on their own",
                ));
            }
            (None, _) => None,
        };

        Ok(AvroSchemaDecoder {
            registry,
            reader_schema: reader_schema.map(Arc::new),
            schema_cache: InMemoryCache::new(
                Some(self.cache_capacity.max(1)),
                avro_schema_lookup_cancelled,
            )
            .named("avro.decoder.schema"),
            rules: self.rules,
        })
    }
}

fn mixed_reader_forms(setter: &'static str) -> SchemaRegError {
    SchemaRegError::config(format!(
        "AvroSchemaDecoder: the reader schema and `{setter}` were given in different \
         forms; supply both as JSON, or both already parsed"
    ))
}

impl<C: SchemaRegistryClient> Default for AvroSchemaDecoderBuilder<C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C> std::fmt::Debug for AvroSchemaDecoderBuilder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AvroSchemaDecoderBuilder")
            .field("registry", &self.registry.is_some())
            .field("reader_schema_set", &self.reader_schema.is_some())
            .field("reader_dependencies", &self.reader_dependencies.len())
            .field("cache_capacity", &self.cache_capacity)
            .finish()
    }
}

impl<C> std::fmt::Debug for AvroSchemaEncoder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AvroSchemaEncoder")
            .field("schema_fullname", &self.schema_fullname)
            .field("strategy", &self.strategy)
            .field("references", &self.references.len())
            .field("resolution", &self.resolution)
            .field("framing", &self.framing)
            .field("cached_subjects", &self.cache.len())
            .finish_non_exhaustive()
    }
}

impl<C> std::fmt::Debug for AvroSchemaEncoderBuilder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AvroSchemaEncoderBuilder")
            .field("registry", &self.registry.is_some())
            .field("schema_set", &self.schema.is_some())
            .field("dependencies", &self.dependencies.len())
            .field("strategy", &self.strategy)
            .field("references", &self.references.len())
            .field("resolution", &self.resolution)
            .field("framing", &self.framing)
            .finish()
    }
}
