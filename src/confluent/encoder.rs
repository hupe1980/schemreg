//! Confluent wire-format schema encoder.

use std::fmt;

use bytes::Bytes;

use crate::cache::DEFAULT_CACHE_CAPACITY;
use crate::cache_inner::InMemoryCache;
use crate::error::{Result, SchemaRegError};
use crate::resolver::{
    ContractPolicy, Framing, SchemaResolution, resolve_schema_key, subject_resolution_cancelled,
};
use crate::subject::SubjectNameStrategy;
use crate::traits::SchemaRegistryClient;
use crate::types::{EncodeTarget, SchemaId, SchemaKey, SchemaReference, SchemaType};
use crate::wire::{RecordHeaders, SchemaIdPlacement, check_headers, frame_record};

/// Frames payloads you serialized yourself — with any library, in any of the
/// three formats — for a Confluent-compatible registry.
///
/// It resolves the subject (registering the schema by default), caches the
/// identifier, and writes it as a wire prefix or as a schema-id header, per
/// [`placement`](ConfluentSchemaEncoderBuilder::placement). To serialize *and*
/// frame in one step use the format codecs, which share this shape.
pub struct ConfluentSchemaEncoder<C> {
    registry: C,
    schema: String,
    schema_type: SchemaType,
    strategy: SubjectNameStrategy,
    record_name: Option<String>,
    placement: SchemaIdPlacement,
    contract: ContractPolicy,
    references: Vec<SchemaReference>,
    /// For Protobuf schemas: the message-index path used when framing payloads.
    ///
    /// Identifies which message type in the `.proto` file the payload belongs to.
    /// The default `[0]` encodes the first top-level message, which covers the
    /// vast majority of real-world schemas. Override when using nested messages
    /// or a non-zero file-level message position.
    protobuf_message_indexes: Vec<u32>,
    /// How a subject is turned into an identifier — register, look up, or
    /// follow the subject's latest version.
    resolution: SchemaResolution,
    /// Which wire-format version the identifier is framed as.
    framing: Framing,
    /// Bounded, coalescing cache of resolved `subject → SchemaKey` mappings.
    ///
    /// Shares [`InMemoryCache`] with the registry and codec caches, so the
    /// cancellation and invalidation-race guarantees are identical rather than
    /// re-derived per encoder.
    key_cache: InMemoryCache<String, SchemaKey>,
}

impl<C: SchemaRegistryClient> ConfluentSchemaEncoder<C> {
    /// Create a builder for `ConfluentSchemaEncoder`.
    pub fn builder() -> ConfluentSchemaEncoderBuilder<C> {
        ConfluentSchemaEncoderBuilder::new()
    }

    async fn resolve_key(&self, subject: &str) -> Result<SchemaKey> {
        let key = self
            .key_cache
            .get_or_fetch(subject.to_string(), || async {
                resolve_schema_key(
                    &self.registry,
                    self.resolution,
                    self.framing,
                    subject,
                    &self.schema,
                    self.schema_type,
                    &self.references,
                    &self.contract,
                )
                .await
                .map(std::sync::Arc::new)
            })
            .await?;
        Ok(*key)
    }

    /// The subject this encoder would use for `topic` and `target`.
    fn subject_for(&self, topic: &str, target: EncodeTarget) -> Result<String> {
        self.strategy
            .subject_name(topic, self.record_name.as_deref(), target)
    }

    /// The Protobuf message-index path, when the schema type calls for one.
    fn message_indexes(&self) -> Option<&[u32]> {
        (self.schema_type == SchemaType::Protobuf)
            .then_some(self.protobuf_message_indexes.as_slice())
    }

    /// The cached identifier for `subject`, without ever resolving it.
    fn cached_key(&self, subject: String) -> Result<SchemaKey> {
        self.key_cache
            .get(&subject)
            .map(|key| *key)
            .ok_or_else(|| SchemaRegError::subject_not_prepared(subject))
    }

    /// Resolve the subject for `topic` and `target` now, exactly as the first
    /// [`encode`](Self::encode) would, and return the identifier it frames with.
    ///
    /// Call it at startup: a [`LookupOnly`](SchemaResolution::LookupOnly)
    /// producer whose schema is not registered fails here rather than on its
    /// first record, and the synchronous [`try_encode`](Self::try_encode) works
    /// from then on.
    ///
    /// # Errors
    ///
    /// A strategy error, or the registry's error while resolving the subject.
    #[tracing::instrument(name = "schemreg.prepare", level = "debug", skip_all, fields(schemreg.codec = "confluent", schemreg.target = %target))]
    pub async fn prepare(&self, topic: &str, target: EncodeTarget) -> Result<SchemaKey> {
        self.resolve_key(&self.subject_for(topic, target)?).await
    }

    /// Frame an already-serialized `payload` with the subject's identifier and
    /// bring the record's `headers` in line with it.
    ///
    /// With prefix placement (the default) the identifier is prepended and any
    /// schema-id header of `target`'s side is removed — one copied from an
    /// inbound record would otherwise win at decode time. With header placement
    /// the payload is returned as is and that side's schema-id header is
    /// replaced. Pass `()` for a record without headers; see [`RecordHeaders`].
    ///
    /// # Errors
    ///
    /// A strategy error, the registry's error while resolving the subject, or
    /// a configuration error for header placement with `()` as the headers.
    pub async fn encode(
        &self,
        payload: impl Into<Bytes>,
        topic: &str,
        target: EncodeTarget,
        headers: impl RecordHeaders,
    ) -> Result<Bytes> {
        check_headers(self.placement, &headers)?;
        let key = self.prepare(topic, target).await?;
        let payload: Bytes = payload.into();
        frame_record(
            target,
            self.placement,
            key,
            self.message_indexes(),
            payload,
            headers,
        )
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
    pub fn try_encode(
        &self,
        payload: impl Into<Bytes>,
        topic: &str,
        target: EncodeTarget,
        headers: impl RecordHeaders,
    ) -> Result<Bytes> {
        let key = self.cached_key(self.subject_for(topic, target)?)?;
        let payload: Bytes = payload.into();
        frame_record(
            target,
            self.placement,
            key,
            self.message_indexes(),
            payload,
            headers,
        )
    }

    /// Return the cached identifier for the given subject, if already resolved.
    ///
    /// Returns `None` if the subject has not yet been encoded against or
    /// [prepared](Self::prepare). Never triggers a resolution.
    pub fn cached_schema_key(&self, subject: &str) -> Option<SchemaKey> {
        self.key_cache.peek(&subject.to_string()).map(|key| *key)
    }

    /// Return the cached schema ID for the given subject, if already resolved
    /// **and** framed as a numeric ID.
    ///
    /// `None` also when the encoder frames with a GUID — see
    /// [`cached_schema_key`](Self::cached_schema_key).
    pub fn cached_schema_id(&self, subject: &str) -> Option<SchemaId> {
        self.cached_schema_key(subject).and_then(SchemaKey::as_id)
    }

    /// Number of `subject → identifier` mappings currently cached.
    pub fn cached_subject_count(&self) -> usize {
        self.key_cache.len()
    }

    /// Hit, miss, eviction and fill counters of the subject cache; see
    /// [`CacheStats`](crate::CacheStats).
    #[must_use]
    pub fn stats(&self) -> crate::CacheStats {
        self.key_cache.stats()
    }

    /// Forget the cached identifier for `subject`, forcing the next encode to
    /// resolve it again.
    ///
    /// Useful after a subject is deleted and recreated, and the way to pick up a
    /// new version under [`SchemaResolution::UseLatestVersion`] without a
    /// restart.
    pub fn invalidate_subject(&self, subject: &str) {
        self.key_cache.invalidate(&subject.to_string());
    }
}

impl<C: SchemaRegistryClient> fmt::Debug for ConfluentSchemaEncoder<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConfluentSchemaEncoder")
            .field("schema_type", &self.schema_type)
            .field("strategy", &self.strategy)
            .field("resolution", &self.resolution)
            .field("framing", &self.framing)
            .field("placement", &self.placement)
            .field("cached_subjects", &self.key_cache.len())
            .finish()
    }
}

/// Builder for [`ConfluentSchemaEncoder`].
#[must_use = "a builder does nothing until `build` is called"]
pub struct ConfluentSchemaEncoderBuilder<C> {
    registry: Option<C>,
    schema: Option<String>,
    schema_type: SchemaType,
    strategy: SubjectNameStrategy,
    record_name: Option<String>,
    placement: SchemaIdPlacement,
    contract: ContractPolicy,
    references: Vec<SchemaReference>,
    protobuf_message_indexes: Vec<u32>,
    resolution: SchemaResolution,
    framing: Framing,
    cache_capacity: usize,
}

impl<C: SchemaRegistryClient> ConfluentSchemaEncoderBuilder<C> {
    fn new() -> Self {
        Self {
            registry: None,
            schema: None,
            schema_type: SchemaType::Avro,
            strategy: SubjectNameStrategy::TopicName,
            record_name: None,
            placement: SchemaIdPlacement::Prefix,
            contract: ContractPolicy::default(),
            references: Vec::new(),
            protobuf_message_indexes: vec![0],
            resolution: SchemaResolution::default(),
            framing: Framing::default(),
            cache_capacity: DEFAULT_CACHE_CAPACITY,
        }
    }

    /// Choose how a subject resolves to an identifier
    /// (default: [`SchemaResolution::AutoRegister`]).
    ///
    /// The default writes to the registry. Set
    /// [`SchemaResolution::LookupOnly`] wherever schemas are owned by CI.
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

    /// The record name for the `RecordName` and `TopicRecordName` subject
    /// strategies; `TopicName` ignores it.
    pub fn record_name(mut self, name: impl Into<String>) -> Self {
        self.record_name = Some(name.into());
        self
    }

    /// Bound the `subject → identifier` cache (default:
    /// [`DEFAULT_CACHE_CAPACITY`]). Values below 1 are clamped to 1.
    pub fn cache_capacity(mut self, capacity: usize) -> Self {
        self.cache_capacity = capacity;
        self
    }

    /// Set the registry client (required).
    pub fn registry(mut self, registry: C) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Set the schema definition string and type (required).
    pub fn schema(mut self, schema: impl Into<String>, schema_type: SchemaType) -> Self {
        self.schema = Some(schema.into());
        self.schema_type = schema_type;
        self
    }

    /// Set the subject name strategy (default: [`SubjectNameStrategy::TopicName`]).
    pub fn strategy(mut self, strategy: SubjectNameStrategy) -> Self {
        self.strategy = strategy;
        self
    }

    /// Set schema references (default: empty).
    pub fn references(mut self, references: Vec<SchemaReference>) -> Self {
        self.references = references;
        self
    }

    /// Set the Protobuf message-index path for wire framing.
    ///
    /// Only used when the schema type is [`SchemaType::Protobuf`]. The default
    /// `[0]` encodes the first top-level message type, which is correct for the
    /// vast majority of schemas. Override when encoding a nested message or a
    /// message at a non-zero position in the `.proto` file.
    pub fn protobuf_message_indexes(mut self, indexes: Vec<u32>) -> Self {
        self.protobuf_message_indexes = indexes;
        self
    }

    /// Build the encoder.
    pub fn build(self) -> Result<ConfluentSchemaEncoder<C>> {
        self.contract.validate(self.resolution)?;
        let refresh_age = self.contract.refresh_age(self.resolution);
        let registry = self.registry.ok_or_else(|| {
            SchemaRegError::config("ConfluentSchemaEncoder: registry must be set")
        })?;
        let schema = self
            .schema
            .ok_or_else(|| SchemaRegError::config("ConfluentSchemaEncoder: schema must be set"))?;
        Ok(ConfluentSchemaEncoder {
            registry,
            schema,
            schema_type: self.schema_type,
            strategy: self.strategy,
            record_name: self.record_name,
            placement: self.placement,
            contract: self.contract,
            references: self.references,
            protobuf_message_indexes: self.protobuf_message_indexes,
            resolution: self.resolution,
            framing: self.framing,
            key_cache: InMemoryCache::new(
                Some(self.cache_capacity.max(1)),
                subject_resolution_cancelled,
            )
            .named("confluent.encoder.subject")
            .refresh_after(refresh_age),
        })
    }
}

impl<C> fmt::Debug for ConfluentSchemaEncoderBuilder<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConfluentSchemaEncoderBuilder")
            .field("registry", &self.registry.is_some())
            .field("schema_set", &self.schema.is_some())
            .field("schema_type", &self.schema_type)
            .field("strategy", &self.strategy)
            .field("references", &self.references.len())
            .field("protobuf_message_indexes", &self.protobuf_message_indexes)
            .field("resolution", &self.resolution)
            .field("framing", &self.framing)
            .field("placement", &self.placement)
            .finish()
    }
}
