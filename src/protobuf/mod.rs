//! Protobuf serialisation + Confluent wire-format framing, with the
//! message-index path derived automatically from the message descriptor.
//!
//! # Feature requirement
//!
//! Gated behind the **`protobuf`** Cargo feature:
//!
//! ```toml
//! [dependencies]
//! schemreg = { version = "0.13", features = ["protobuf"] }
//! ```
//!
//! # Why this module exists
//!
//! Framing a Protobuf payload for Confluent Schema Registry needs one thing
//! Avro and JSON Schema do not: the **message-index path**, identifying which
//! message type inside the registered `.proto` file was serialised.
//!
//! Getting that path wrong is not a clean failure. The consumer slices the
//! payload at the wrong offset and hands the Protobuf runtime bytes that are
//! *almost* a valid message. Requiring callers to hand-write
//! `&[1, 0]` next to every encode is a standing invitation to that bug —
//! especially since the correct value changes when someone reorders messages in
//! the `.proto` file, with nothing at the call site to notice.
//!
//! [`ProtobufSchemaEncoder`] derives the path from the compiled descriptor
//! instead, so it is correct by construction and stays correct when the
//! `.proto` changes.
//!
//! # How the path is derived
//!
//! `prost-reflect` exposes each message's location within its
//! `FileDescriptorProto` as a field path. In that encoding, field 4 is
//! `message_type` (top-level messages) and field 3 is `nested_type`:
//!
//! | Message | Descriptor path | Confluent index |
//! |---|---|---|
//! | first top-level | `[4, 0]` | `[0]` |
//! | third top-level | `[4, 2]` | `[2]` |
//! | first nested in the second | `[4, 1, 3, 0]` | `[1, 0]` |
//!
//! The Confluent index is every second element starting at position 1 — see
//! [`message_index_path`].
//!
//! # Example
//!
//! ```rust,ignore
//! use schemreg::protobuf::{ProtobufSchemaDecoder, ProtobufSchemaEncoder};
//! use schemreg::EncodeTarget;
//!
//! // `Order` derives prost::Message + prost_reflect::ReflectMessage
//! // (e.g. via prost-build with `file_descriptor_set_path`).
//! let encoder = ProtobufSchemaEncoder::builder()
//!     .registry(registry.clone())
//!     .schema(PROTO_SOURCE)            // the .proto text, registered as-is
//!     .descriptor(Order::default().descriptor())
//!     .build()?;
//!
//! let framed = encoder.encode(&order, "orders", EncodeTarget::Value, ()).await?;
//!
//! let decoder = ProtobufSchemaDecoder::new(registry);
//! let decoded: Order = decoder.decode(framed).await?;
//! ```

#[cfg(feature = "protobuf-dynamic")]
mod dynamic;
#[cfg(feature = "protobuf-dynamic")]
pub use dynamic::{DynamicProtobufDecoder, DynamicProtobufDecoderBuilder};

use std::sync::Arc;

/// The `prost` and `prost-reflect` versions this module is built on,
/// re-exported so generated messages and descriptors match exactly.
pub use {prost, prost_reflect};

use bytes::Bytes;
use prost::Message;
use prost_reflect::{DynamicMessage, MessageDescriptor};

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

/// Field number of `FileDescriptorProto.message_type`.
const FILE_MESSAGE_TYPE_FIELD: i32 = 4;
/// Field number of `DescriptorProto.nested_type`.
const NESTED_TYPE_FIELD: i32 = 3;

/// Derive the Confluent message-index path for `descriptor`.
///
/// Returns the sequence Confluent's serde writes between the 5-byte header and
/// the Protobuf payload: the position of the message among its file's top-level
/// messages, followed by one position per level of nesting.
///
/// # Errors
///
/// Returns a configuration error if the descriptor's path is not a well-formed
/// `message_type` / `nested_type` chain — which would mean the descriptor
/// describes something other than a message (an enum, a service) and the caller
/// has passed the wrong thing.
///
/// # Example
///
/// ```rust,ignore
/// let path = message_index_path(&Order::default().descriptor())?;
/// assert_eq!(path, vec![0]); // first top-level message
/// ```
pub fn message_index_path(descriptor: &MessageDescriptor) -> Result<Vec<u32>> {
    message_index_path_from(descriptor.path(), descriptor.full_name())
}

/// The whole of [`message_index_path`], over a raw descriptor path.
///
/// Split out so the tests can drive malformed shapes — an enum's path, an odd
/// length — that `prost-reflect` will not construct. A test that re-implemented
/// this validation would pass while the real function was broken.
fn message_index_path_from(path: &[i32], full_name: &str) -> Result<Vec<u32>> {
    // A message path alternates (field number, index): [4, i] then [3, j]...
    if path.len() < 2 || !path.len().is_multiple_of(2) {
        return Err(SchemaRegError::config(format!(
            "descriptor for '{full_name}' has an unexpected path {path:?}; expected an \
             alternating message_type/nested_type chain"
        )));
    }
    if path[0] != FILE_MESSAGE_TYPE_FIELD {
        return Err(SchemaRegError::config(format!(
            "descriptor for '{full_name}' does not start at FileDescriptorProto.message_type \
             (field {FILE_MESSAGE_TYPE_FIELD}); got field {}",
            path[0]
        )));
    }
    for (level, chunk) in path.as_chunks::<2>().0.iter().enumerate().skip(1) {
        if chunk[0] != NESTED_TYPE_FIELD {
            return Err(SchemaRegError::config(format!(
                "descriptor for '{full_name}' has a non-nested_type segment at level {level}: \
                 expected field {NESTED_TYPE_FIELD}, got {}",
                chunk[0]
            )));
        }
    }

    path.iter()
        .skip(1)
        .step_by(2)
        .map(|&position| {
            u32::try_from(position).map_err(|_| {
                SchemaRegError::config(format!(
                    "descriptor for '{full_name}' has a negative position {position} in its path"
                ))
            })
        })
        .collect()
}

// ── Encoder ───────────────────────────────────────────────────────────────

/// Cached subject-resolution entry.
struct EncoderEntry {
    key: SchemaKey,
    rules: CompiledRules,
}

/// Serialises a [`prost::Message`] to Confluent-framed Protobuf bytes.
///
/// On the first call for a given subject the encoder registers the `.proto`
/// source with the registry and caches the assigned schema ID. Subsequent
/// encodes hit only the in-memory cache; concurrent cold calls for the same
/// subject coalesce behind a single registration.
///
/// The message-index path is computed once at build time from the descriptor,
/// so it costs nothing per message and cannot drift from the `.proto`.
pub struct ProtobufSchemaEncoder<C> {
    registry: C,
    schema_str: String,
    message_indexes: Vec<u32>,
    /// The message type, whose name the record-name subject strategies use.
    descriptor: MessageDescriptor,
    strategy: SubjectNameStrategy,
    references: Vec<SchemaReference>,
    resolution: SchemaResolution,
    framing: Framing,
    placement: SchemaIdPlacement,
    contract: ContractPolicy,
    cache: InMemoryCache<String, EncoderEntry>,
}

impl<C> std::fmt::Debug for ProtobufSchemaEncoder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProtobufSchemaEncoder")
            .field("full_name", &self.descriptor.full_name())
            .field("message_indexes", &self.message_indexes)
            .field("strategy", &self.strategy)
            .field("resolution", &self.resolution)
            .field("framing", &self.framing)
            .field("placement", &self.placement)
            .field("cached_subjects", &self.cache.len())
            .finish_non_exhaustive()
    }
}

impl<C: SchemaRegistryClient> ProtobufSchemaEncoder<C> {
    /// Create a builder for `ProtobufSchemaEncoder`.
    pub fn builder() -> ProtobufSchemaEncoderBuilder<C> {
        ProtobufSchemaEncoderBuilder::new()
    }

    /// The message-index path this encoder frames with.
    ///
    /// Derived from the descriptor unless overridden with
    /// [`message_indexes`](ProtobufSchemaEncoderBuilder::message_indexes).
    #[must_use]
    pub fn message_indexes(&self) -> &[u32] {
        &self.message_indexes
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

    async fn resolve_subject(&self, subject: &str) -> Result<Arc<EncoderEntry>> {
        self.cache
            .get_or_fetch(subject.to_string(), || async {
                let resolved = resolve_subject_schema(
                    &self.registry,
                    self.resolution,
                    self.framing,
                    subject,
                    &self.schema_str,
                    SchemaType::Protobuf,
                    &self.references,
                    &self.contract,
                )
                .await?;
                resolved
                    .rules
                    .check_protobuf_types([self.descriptor.clone()])?;
                Ok(Arc::new(EncoderEntry {
                    key: resolved.key,
                    rules: resolved.rules,
                }))
            })
            .await
    }

    /// The subject `topic` and `target` map to under the configured strategy.
    fn subject(&self, topic: &str, target: EncodeTarget) -> Result<String> {
        self.strategy
            .subject_name(topic, Some(self.descriptor.full_name()), target)
    }

    /// The cached identifier for `subject`, without ever resolving it.
    fn cached_entry(&self, subject: String) -> Result<Arc<EncoderEntry>> {
        self.cache
            .get(&subject)
            .ok_or_else(|| SchemaRegError::subject_not_prepared(subject))
    }

    fn frame<M: Message>(
        &self,
        entry: &EncoderEntry,
        message: &M,
        target: EncodeTarget,
        headers: impl RecordHeaders,
    ) -> Result<Bytes> {
        let raw = message.encode_to_vec();
        check_rules(&entry.rules, &self.descriptor, &raw)?;
        frame_record(
            target,
            self.placement,
            entry.key,
            Some(&self.message_indexes),
            raw,
            headers,
        )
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
    /// As [`encode`](Self::encode).
    #[tracing::instrument(name = "schemreg.prepare", level = "debug", skip_all, fields(schemreg.codec = "protobuf", schemreg.target = %target))]
    pub async fn prepare(&self, topic: &str, target: EncodeTarget) -> Result<SchemaKey> {
        let subject = self.subject(topic, target)?;
        Ok(self.resolve_subject(&subject).await?.key)
    }

    /// Serialize `message`, frame it with the subject's identifier and the
    /// message-index path, and bring the record's `headers` in line with it.
    ///
    /// With prefix placement (the default) identifier and path are prepended
    /// and any schema-id header of `target`'s side is removed, so a header
    /// copied from an inbound record cannot win at decode time; with header
    /// placement both travel in that side's schema-id header, which is
    /// replaced, and the payload is bare Protobuf. Pass `()` for a record
    /// without headers; see [`RecordHeaders`].
    ///
    /// # Errors
    ///
    /// The subject cannot be resolved (registry or configuration error), or
    /// header placement with `()` as the headers. Protobuf serialization itself
    /// is infallible for a well-formed `prost` message.
    pub async fn encode<M: Message>(
        &self,
        message: &M,
        topic: &str,
        target: EncodeTarget,
        headers: impl RecordHeaders,
    ) -> Result<Bytes> {
        check_headers(self.placement, &headers)?;
        let entry = self.resolve_subject(&self.subject(topic, target)?).await?;
        self.frame(&entry, message, target, headers)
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
    pub fn try_encode<M: Message>(
        &self,
        message: &M,
        topic: &str,
        target: EncodeTarget,
        headers: impl RecordHeaders,
    ) -> Result<Bytes> {
        let entry = self.cached_entry(self.subject(topic, target)?)?;
        self.frame(&entry, message, target, headers)
    }
}

/// Builder for [`ProtobufSchemaEncoder`].
#[must_use = "a builder does nothing until `build` is called"]
pub struct ProtobufSchemaEncoderBuilder<C> {
    registry: Option<C>,
    schema: Option<String>,
    descriptor: Option<MessageDescriptor>,
    message_indexes: Option<Vec<u32>>,
    strategy: SubjectNameStrategy,
    references: Vec<SchemaReference>,
    resolution: SchemaResolution,
    framing: Framing,
    placement: SchemaIdPlacement,
    contract: ContractPolicy,
    cache_capacity: usize,
}

impl<C> std::fmt::Debug for ProtobufSchemaEncoderBuilder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProtobufSchemaEncoderBuilder")
            .field("registry", &self.registry.is_some())
            .field("schema_set", &self.schema.is_some())
            .field(
                "descriptor",
                &self.descriptor.as_ref().map(|d| d.full_name().to_string()),
            )
            .field("message_indexes", &self.message_indexes)
            .field("strategy", &self.strategy)
            .field("resolution", &self.resolution)
            .field("framing", &self.framing)
            .finish()
    }
}

impl<C: SchemaRegistryClient> ProtobufSchemaEncoderBuilder<C> {
    fn new() -> Self {
        Self {
            registry: None,
            schema: None,
            descriptor: None,
            message_indexes: None,
            strategy: SubjectNameStrategy::TopicName,
            references: Vec::new(),
            resolution: SchemaResolution::default(),
            framing: Framing::default(),
            placement: SchemaIdPlacement::Prefix,
            contract: ContractPolicy::for_records(Records::Protobuf),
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

    /// Set the schema registry client (required).
    pub fn registry(mut self, registry: C) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Set the `.proto` source text registered with the registry (required).
    ///
    /// This is the schema *as the registry stores it* — the file content, not a
    /// descriptor. Consumers in other languages resolve it by ID.
    pub fn schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = Some(schema.into());
        self
    }

    /// Set the descriptor of the message type being encoded (required).
    ///
    /// The message-index path and the fully-qualified record name are both
    /// derived from it. With `prost-reflect`, obtain one via
    /// `MyMessage::default().descriptor()`.
    pub fn descriptor(mut self, descriptor: MessageDescriptor) -> Self {
        self.descriptor = Some(descriptor);
        self
    }

    /// Override the derived message-index path.
    ///
    /// Rarely needed — the derived value is correct whenever the descriptor
    /// comes from the same `.proto` that was registered. Use this only when the
    /// registered schema's message ordering differs from the compiled
    /// descriptor's, which is itself a situation worth fixing at the source.
    pub fn message_indexes(mut self, indexes: Vec<u32>) -> Self {
        self.message_indexes = Some(indexes);
        self
    }

    /// Set the subject name strategy (default: `TopicName`).
    pub fn strategy(mut self, strategy: SubjectNameStrategy) -> Self {
        self.strategy = strategy;
        self
    }

    /// Set schema references (default: empty).
    ///
    /// Protobuf schemas that `import` another `.proto` need one reference per
    /// import, naming the subject the imported file is registered under.
    pub fn references(mut self, references: Vec<SchemaReference>) -> Self {
        self.references = references;
        self
    }

    /// Bound the `subject → schema ID` cache (default:
    /// [`DEFAULT_CACHE_CAPACITY`]).
    pub fn cache_capacity(mut self, capacity: usize) -> Self {
        self.cache_capacity = capacity;
        self
    }

    /// Build the encoder.
    ///
    /// # Errors
    ///
    /// Returns a configuration error if `registry`, `schema`, or `descriptor`
    /// was not set, or if the message-index path cannot be derived from the
    /// descriptor.
    pub fn build(self) -> Result<ProtobufSchemaEncoder<C>> {
        self.contract.validate(self.resolution)?;
        let refresh_age = self.contract.refresh_age(self.resolution);
        let registry = self
            .registry
            .ok_or_else(|| SchemaRegError::config("ProtobufSchemaEncoder: registry must be set"))?;
        let schema_str = self
            .schema
            .ok_or_else(|| SchemaRegError::config("ProtobufSchemaEncoder: schema must be set"))?;
        let descriptor = self.descriptor.ok_or_else(|| {
            SchemaRegError::config(
                "ProtobufSchemaEncoder: descriptor must be set — it is what makes the \
                 message-index path correct by construction",
            )
        })?;

        let message_indexes = match self.message_indexes {
            Some(explicit) => explicit,
            None => message_index_path(&descriptor)?,
        };

        Ok(ProtobufSchemaEncoder {
            registry,
            schema_str,
            message_indexes,
            descriptor,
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
            .named("protobuf.encoder.subject")
            .refresh_after(refresh_age),
        })
    }
}

// ── Decoder ───────────────────────────────────────────────────────────────

/// A Confluent-framed Protobuf message, unframed.
#[derive(Debug, Clone)]
pub struct UnframedProtobuf {
    /// The schema identifier — an ID (v0) or a GUID (v1).
    pub key: SchemaKey,
    /// Message-index path identifying which message type was serialised.
    pub message_indexes: Vec<u32>,
    /// The Protobuf payload, framing and message-index stripped.
    pub payload: Bytes,
    /// Whether the identifier came from a wire prefix or a record header.
    pub placement: SchemaIdPlacement,
}

/// Strips Confluent framing from a Protobuf message and decodes it with `prost`.
///
/// # Verifying the message type
///
/// A Protobuf payload does not identify its own type — the message-index path
/// does. Decoding `Invoice` bytes as an `Order` usually *succeeds*, silently,
/// producing a struct full of defaults and unknown fields.
///
/// [`expected_descriptor`](ProtobufSchemaDecoderBuilder::expected_descriptor) narrows that
/// hole: the decoder checks the wire message-index path against the expected
/// type's and rejects a mismatch. The path names a message's position within
/// its `.proto` file, not the file, so it tells `Order` from `Invoice` in the
/// same file but not the first message of one file from the first of another.
/// Where several files share a topic, check the schema too:
/// [`schema_for`](Self::schema_for) returns the registered source.
///
/// # The writer schema
///
/// `prost` needs no schema to decode, but data-contract rules live on it. The
/// first record naming a schema therefore fetches it, checks that it is
/// Protobuf and refuses rules this crate cannot run; later records are served
/// from the cache. [`RulePolicy::Ignore`](crate::RulePolicy::Ignore) skips all
/// of that and never calls the registry.
pub struct ProtobufSchemaDecoder<C> {
    registry: C,
    expected_indexes: Option<Vec<u32>>,
    expected: Option<MessageDescriptor>,
    rules: crate::RulePolicy,
    /// The rules of every writer schema seen, already checked to be Protobuf.
    schema_cache: InMemoryCache<SchemaKey, CompiledRules>,
}

/// Fetch the writer schema for `key` if a Protobuf decoder may read with it.
async fn fetch_writer<C: SchemaRegistryClient>(
    registry: &C,
    key: SchemaKey,
    rules: crate::RulePolicy,
    records: Records,
) -> Result<(Arc<crate::types::Schema>, CompiledRules)> {
    let schema = registry.get_schema_by_key(key).await?;
    let rules = rules
        .prepare(&schema, None, Direction::Read, records)
        .await?;
    if schema.schema_type != SchemaType::Protobuf {
        return Err(SchemaRegError::wire_format(format!(
            "schema {key} is registered as {}, not Protobuf; this record \
             belongs to another decoder",
            schema.schema_type
        )));
    }
    Ok((schema, rules))
}

/// Run `rules` on a serialised message of type `descriptor`.
fn check_rules(rules: &CompiledRules, descriptor: &MessageDescriptor, raw: &[u8]) -> Result<()> {
    if rules.is_empty() {
        return Ok(());
    }
    let message = DynamicMessage::decode(descriptor.clone(), raw).map_err(|e| {
        SchemaRegError::wire_format(format!("Protobuf deserialization failed: {e}"))
    })?;
    rules.check_protobuf(&message)
}

fn protobuf_schema_lookup_cancelled(key: &SchemaKey) -> SchemaRegError {
    SchemaRegError::invalid_state(format!(
        "Protobuf schema lookup cancelled before completion for schema {key}"
    ))
}

impl<C> std::fmt::Debug for ProtobufSchemaDecoder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProtobufSchemaDecoder")
            .field("expected_indexes", &self.expected_indexes)
            .field(
                "expected",
                &self.expected.as_ref().map(MessageDescriptor::full_name),
            )
            .finish_non_exhaustive()
    }
}

impl<C: SchemaRegistryClient> ProtobufSchemaDecoder<C> {
    /// A decoder that accepts any message type and refuses unexecuted rules.
    pub fn new(registry: C) -> Self {
        Self {
            registry,
            expected_indexes: None,
            expected: None,
            rules: crate::RulePolicy::Enforce,
            schema_cache: Self::cache(DEFAULT_CACHE_CAPACITY),
        }
    }

    fn cache(capacity: usize) -> InMemoryCache<SchemaKey, CompiledRules> {
        InMemoryCache::new(Some(capacity.max(1)), protobuf_schema_lookup_cancelled)
            .named("protobuf.decoder.schema")
    }

    /// Create a builder for `ProtobufSchemaDecoder`.
    pub fn builder() -> ProtobufSchemaDecoderBuilder<C> {
        ProtobufSchemaDecoderBuilder {
            registry: None,
            expected: None,
            rules: crate::RulePolicy::Enforce,
            cache_capacity: DEFAULT_CACHE_CAPACITY,
        }
    }

    /// Number of writer schemas currently cached.
    pub fn cache_len(&self) -> usize {
        self.schema_cache.len()
    }

    /// Hit, miss, eviction and fill counters of the writer-schema cache; see
    /// [`CacheStats`](crate::CacheStats).
    #[must_use]
    pub fn stats(&self) -> crate::CacheStats {
        self.schema_cache.stats()
    }

    /// Drop every cached writer schema.
    pub fn clear_cache(&self) {
        self.schema_cache.clear();
    }

    /// Fetch and check the writer schema for `key` now, so that
    /// [`try_decode`](Self::try_decode) can decode records naming it.
    ///
    /// A no-op under [`RulePolicy::Ignore`](crate::RulePolicy::Ignore).
    ///
    /// # Errors
    ///
    /// The registry's error, a refused rule, or a schema that is not Protobuf.
    #[tracing::instrument(name = "schemreg.prepare", level = "debug", skip_all, fields(schemreg.codec = "protobuf"))]
    pub async fn prepare(&self, key: impl Into<SchemaKey>) -> Result<()> {
        if self.rules == crate::RulePolicy::Enforce {
            self.writer_rules(key.into()).await?;
        }
        Ok(())
    }

    /// The rules of the writer schema `key`, fetched once.
    async fn writer_rules(&self, key: SchemaKey) -> Result<Arc<CompiledRules>> {
        let records = match self.expected {
            Some(_) => Records::Protobuf,
            None => Records::UntypedProtobuf,
        };
        self.schema_cache
            .get_or_fetch(key, || async move {
                let (_, rules) = fetch_writer(&self.registry, key, self.rules, records).await?;
                rules.check_protobuf_types(self.expected.clone())?;
                Ok(Arc::new(rules))
            })
            .await
    }

    fn read<M: Message + Default>(&self, rules: &CompiledRules, payload: Bytes) -> Result<M> {
        if let Some(expected) = &self.expected {
            check_rules(rules, expected, &payload)?;
        }
        decode_message(payload)
    }

    /// Strip the framing and message-index without decoding.
    ///
    /// Useful for routing: inspect [`message_indexes`](UnframedProtobuf::message_indexes)
    /// to decide which concrete type to decode into. This looks at the framing
    /// only: no registry call, and no check of data-contract rules.
    ///
    /// # Errors
    ///
    /// Returns a wire-format error if the header or the message-index array is
    /// malformed.
    pub fn unframe(&self, record: impl Into<WireRecord>) -> Result<UnframedProtobuf> {
        let unframed = unframe(&record.into(), true)?;
        let message_indexes = unframed.message_indexes.unwrap_or_default();

        if let Some(expected) = &self.expected_indexes
            && message_indexes != *expected
        {
            return Err(SchemaRegError::wire_format(format!(
                "Protobuf message-index {message_indexes:?} does not match the expected \
                 type{} with index {expected:?} — the payload is a different message type",
                self.expected
                    .as_ref()
                    .map(|d| format!(" '{}'", d.full_name()))
                    .unwrap_or_default()
            )));
        }

        Ok(UnframedProtobuf {
            key: unframed.key,
            message_indexes,
            payload: unframed.payload,
            placement: unframed.placement,
        })
    }

    /// Decode a Protobuf record into `M` — prefix-framed bytes, or a
    /// [`WireRecord`] carrying a schema-id header.
    ///
    /// The first record naming a schema fetches it; see the type-level docs.
    ///
    /// # Errors
    ///
    /// Returns an error if the framing is invalid, the message-index does not
    /// match a configured expected descriptor, the writer schema cannot be
    /// fetched or carries refused rules, or the payload is not a valid
    /// encoding of `M`.
    pub async fn decode<M: Message + Default>(&self, record: impl Into<WireRecord>) -> Result<M> {
        let unframed = self.unframe(record)?;
        if self.rules == crate::RulePolicy::Ignore {
            return decode_message(unframed.payload);
        }
        let rules = self.writer_rules(unframed.key).await?;
        self.read(&rules, unframed.payload)
    }

    /// [`decode`](Self::decode), synchronously, from the schema cache only.
    ///
    /// Never calls the registry and never blocks.
    ///
    /// # Errors
    ///
    /// [`SchemaRegError::NotCached`] on a cold schema — [`prepare`](Self::prepare)
    /// it, or fall back to [`decode`](Self::decode); otherwise as
    /// [`decode`](Self::decode).
    pub fn try_decode<M: Message + Default>(&self, record: impl Into<WireRecord>) -> Result<M> {
        let unframed = self.unframe(record)?;
        if self.rules == crate::RulePolicy::Ignore {
            return decode_message(unframed.payload);
        }
        let rules = self
            .schema_cache
            .get(&unframed.key)
            .ok_or_else(|| SchemaRegError::schema_not_cached(unframed.key))?;
        self.read(&rules, unframed.payload)
    }

    /// Fetch the registered `.proto` source behind a framed message.
    ///
    /// # Errors
    ///
    /// Returns an error if the framing is invalid or the registry lookup fails.
    pub async fn schema_for(
        &self,
        record: impl Into<WireRecord>,
    ) -> Result<Arc<crate::types::Schema>> {
        let unframed = self.unframe(record)?;
        self.registry.get_schema_by_key(unframed.key).await
    }
}

fn decode_message<M: Message + Default>(payload: Bytes) -> Result<M> {
    M::decode(payload)
        .map_err(|e| SchemaRegError::wire_format(format!("Protobuf deserialization failed: {e}")))
}

// ── ProtobufSchemaDecoderBuilder ──────────────────────────────────────────

/// Builder for [`ProtobufSchemaDecoder`]; only [`registry`](Self::registry) is
/// required, and `ProtobufSchemaDecoder::new(registry)` takes every default.
#[must_use = "a builder does nothing until `build` is called"]
pub struct ProtobufSchemaDecoderBuilder<C> {
    registry: Option<C>,
    expected: Option<MessageDescriptor>,
    rules: crate::RulePolicy,
    cache_capacity: usize,
}

impl<C: SchemaRegistryClient> ProtobufSchemaDecoderBuilder<C> {
    /// Set the registry client (required).
    pub fn registry(mut self, registry: C) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Reject records whose message-index path does not match `descriptor`'s.
    ///
    /// Turns a silent mis-decode between messages of one `.proto` file into a
    /// loud [`SchemaRegError::WireFormat`]. The path does not identify the
    /// file; see [`ProtobufSchemaDecoder`].
    pub fn expected_descriptor(mut self, descriptor: MessageDescriptor) -> Self {
        self.expected = Some(descriptor);
        self
    }

    /// What to do with a writer schema whose data-contract rules apply on
    /// read (default: [`RulePolicy::Enforce`](crate::RulePolicy::Enforce)).
    ///
    /// Under [`Ignore`](crate::RulePolicy::Ignore) the decoder never calls the
    /// registry.
    pub fn rule_policy(mut self, policy: crate::RulePolicy) -> Self {
        self.rules = policy;
        self
    }

    /// Bound the writer-schema cache (default: [`DEFAULT_CACHE_CAPACITY`]).
    /// Values below 1 are clamped to 1.
    pub fn cache_capacity(mut self, capacity: usize) -> Self {
        self.cache_capacity = capacity;
        self
    }

    /// Build the decoder.
    ///
    /// # Errors
    ///
    /// A configuration error if no registry was set or the expected
    /// descriptor's message-index path cannot be derived.
    pub fn build(self) -> Result<ProtobufSchemaDecoder<C>> {
        let registry = self
            .registry
            .ok_or_else(|| SchemaRegError::config("ProtobufSchemaDecoder: registry must be set"))?;
        let expected_indexes = self.expected.as_ref().map(message_index_path).transpose()?;
        Ok(ProtobufSchemaDecoder {
            registry,
            expected_indexes,
            expected: self.expected,
            rules: self.rules,
            schema_cache: ProtobufSchemaDecoder::<C>::cache(self.cache_capacity),
        })
    }
}

impl<C> std::fmt::Debug for ProtobufSchemaDecoderBuilder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProtobufSchemaDecoderBuilder")
            .field("registry", &self.registry.is_some())
            .field(
                "expected",
                &self.expected.as_ref().map(MessageDescriptor::full_name),
            )
            .finish()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use prost_reflect::DescriptorPool;
    use prost_reflect::prost_types::{DescriptorProto, FileDescriptorProto, FileDescriptorSet};

    /// Build a descriptor pool for a synthetic `.proto` with this shape:
    ///
    /// ```text
    /// package test;
    /// message Order   { }              // top-level 0        → [0]
    /// message Invoice {                // top-level 1        → [1]
    ///   message Line  { }              //   nested 0         → [1, 0]
    ///   message Tax   {                //   nested 1         → [1, 1]
    ///     message Rate { }             //     nested 0       → [1, 1, 0]
    ///   }
    /// }
    /// message Refund  { }              // top-level 2        → [2]
    /// ```
    ///
    /// Building the pool programmatically keeps this test free of a
    /// `prost-build` step while still exercising real `prost-reflect`
    /// descriptors rather than hand-written path arrays.
    fn test_pool() -> DescriptorPool {
        fn msg(name: &str, nested: Vec<DescriptorProto>) -> DescriptorProto {
            DescriptorProto {
                name: Some(name.to_string()),
                nested_type: nested,
                ..Default::default()
            }
        }

        let file = FileDescriptorProto {
            name: Some("test.proto".to_string()),
            package: Some("test".to_string()),
            syntax: Some("proto3".to_string()),
            message_type: vec![
                msg("Order", vec![]),
                msg(
                    "Invoice",
                    vec![msg("Line", vec![]), msg("Tax", vec![msg("Rate", vec![])])],
                ),
                msg("Refund", vec![]),
            ],
            ..Default::default()
        };

        DescriptorPool::from_file_descriptor_set(FileDescriptorSet { file: vec![file] })
            .expect("the synthetic descriptor set is well-formed")
    }

    fn index_for(pool: &DescriptorPool, name: &str) -> Vec<u32> {
        let Some(descriptor) = pool.get_message_by_name(name) else {
            unreachable!("{name} must exist in the pool")
        };
        message_index_path(&descriptor).expect("path derivation must succeed")
    }

    #[test]
    fn first_top_level_message_derives_the_default_index() {
        assert_eq!(index_for(&test_pool(), "test.Order"), vec![0]);
    }

    #[test]
    fn later_top_level_messages_derive_their_position() {
        let pool = test_pool();
        assert_eq!(index_for(&pool, "test.Invoice"), vec![1]);
        assert_eq!(index_for(&pool, "test.Refund"), vec![2]);
    }

    #[test]
    fn nested_messages_derive_a_multi_segment_path() {
        let pool = test_pool();
        assert_eq!(index_for(&pool, "test.Invoice.Line"), vec![1, 0]);
        assert_eq!(index_for(&pool, "test.Invoice.Tax"), vec![1, 1]);
        assert_eq!(index_for(&pool, "test.Invoice.Tax.Rate"), vec![1, 1, 0]);
    }

    /// Every derived path must survive the wire codec unchanged — this is the
    /// join between descriptor derivation and the Confluent framing.
    #[test]
    fn derived_paths_round_trip_through_the_wire_codec() {
        use crate::wire::{
            decode_protobuf_message_indexes, decode_wire_format, encode_protobuf_wire_format,
        };

        let pool = test_pool();
        for name in [
            "test.Order",
            "test.Invoice",
            "test.Refund",
            "test.Invoice.Line",
            "test.Invoice.Tax",
            "test.Invoice.Tax.Rate",
        ] {
            let indexes = index_for(&pool, name);
            let framed = encode_protobuf_wire_format(1u32, &indexes, b"body");
            let (_, after) = decode_wire_format(&framed).unwrap();
            let (decoded, offset) = decode_protobuf_message_indexes(after).unwrap();
            assert_eq!(decoded, indexes, "{name}");
            assert_eq!(&after[offset..], b"body", "{name}");
        }
    }

    /// The first top-level message must produce the single-`0x00` optimised
    /// framing — this is what makes the common case byte-identical to Java's.
    #[test]
    fn first_message_produces_the_optimised_single_byte_framing() {
        use crate::wire::encode_protobuf_wire_format;

        let indexes = index_for(&test_pool(), "test.Order");
        let framed = encode_protobuf_wire_format(7u32, &indexes, b"x");
        assert_eq!(
            &framed[..],
            &[0x00, 0, 0, 0, 7, 0x00, b'x'][..],
            "path [0] must collapse to one byte"
        );
    }

    /// A descriptor for a *nested* type is still valid — but an enum descriptor
    /// would have a path starting at field 5, which must be rejected rather
    /// than silently producing a plausible-looking wrong index.
    #[test]
    fn a_non_message_path_is_rejected() {
        // Field 5 is FileDescriptorProto.enum_type, not message_type.
        let err = message_index_path_from(&[5, 0], "test.Colour")
            .expect_err("an enum path must be rejected");
        assert!(err.is_config_error(), "{err}");
    }

    #[test]
    fn a_malformed_path_is_rejected() {
        for bad in [vec![], vec![4], vec![4, 0, 3]] {
            assert!(
                message_index_path_from(&bad, "test.X").is_err(),
                "{bad:?} must be rejected"
            );
        }
        // A second segment that is not nested_type (field 3).
        assert!(message_index_path_from(&[4, 0, 2, 1], "test.X").is_err());
        // A negative position cannot be a descriptor index.
        assert!(message_index_path_from(&[4, -1], "test.X").is_err());
    }

    /// The raw-path entry point must agree with the descriptor one, or the
    /// tests above would be validating a different function than production
    /// uses.
    #[test]
    fn the_raw_path_entry_point_matches_the_descriptor_one() {
        let pool = test_pool();
        for name in ["test.Order", "test.Invoice.Tax.Rate"] {
            let Some(descriptor) = pool.get_message_by_name(name) else {
                unreachable!("{name} must exist in the pool")
            };
            assert_eq!(
                message_index_path(&descriptor).ok(),
                message_index_path_from(descriptor.path(), descriptor.full_name()).ok(),
                "{name}"
            );
        }
    }
}
