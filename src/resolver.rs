//! Producer-side schema resolution and framing choice.
//!
//! Every encoder in this crate — [`ConfluentSchemaEncoder`], [`AvroSchemaEncoder`],
//! [`JsonSchemaEncoder`], [`ProtobufSchemaEncoder`] — has to answer the same two
//! questions before it can frame a payload:
//!
//! 1. **Which identifier does this subject resolve to?** — [`SchemaResolution`]
//! 2. **Which framing carries it?** — [`Framing`]
//!
//! Both are configured on the builder and both default to what a first-time
//! user expects: register the schema, frame it with the 4-byte ID.
//!
//! The resolution itself is cached per subject with the same bounded,
//! coalescing map the registry and codec caches use, so N tasks racing on a
//! cold subject issue exactly one round-trip.
//!
//! [`ConfluentSchemaEncoder`]: crate::ConfluentSchemaEncoder
//! [`AvroSchemaEncoder`]: crate::AvroSchemaEncoder
//! [`JsonSchemaEncoder`]: crate::JsonSchemaEncoder
//! [`ProtobufSchemaEncoder`]: crate::ProtobufSchemaEncoder

use crate::contract::{Direction, Records, RulePolicy};
use crate::error::{Result, SchemaRegError, error_code};
use crate::rules::CompiledRules;
use crate::traits::SchemaRegistryClient;
use std::sync::Arc;
use std::time::Duration;

use crate::types::{Schema, SchemaGuid, SchemaId, SchemaKey, SchemaReference, SchemaType};

// ── SchemaResolution ──────────────────────────────────────────────────────

/// How an encoder turns a subject into the identifier it frames with.
///
/// This is the single most consequential producer setting, and the one most
/// often wrong in production: the default writes to the registry.
///
/// | Mode | Round-trip on a cold subject | Registry permission | Schema on the wire |
/// |---|---|---|---|
/// | [`AutoRegister`] *(default)* | `POST /subjects/{s}/versions` | `Subject:Write` | the encoder's own |
/// | [`LookupOnly`] | `POST /subjects/{s}` | `Subject:Read` | the encoder's own |
/// | [`UseLatestVersion`] | `GET /subjects/{s}/versions/latest` | `Subject:Read` | the latest (Avro); the encoder's own (JSON, Protobuf) |
///
/// The first two modes serialise with the schema the encoder was built with;
/// what differs is whether a mismatch is silently papered over (`AutoRegister`
/// creates a new version) or reported (`LookupOnly` fails).
///
/// This mirrors the Confluent Java serdes' `auto.register.schemas` and
/// `use.latest.version` properties, including their defaults.
///
/// [`AutoRegister`]: Self::AutoRegister
/// [`LookupOnly`]: Self::LookupOnly
/// [`UseLatestVersion`]: Self::UseLatestVersion
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum SchemaResolution {
    /// Register the encoder's schema under the subject and use the ID the
    /// registry assigns. **Default**, matching `auto.register.schemas=true`.
    ///
    /// Registration is idempotent: re-registering identical content returns the
    /// existing ID rather than creating a version. The risk is the case where
    /// the content is *not* identical — a field added in a local branch, a
    /// namespace typo — where this silently creates a new production version
    /// from a producer process. Prefer [`LookupOnly`](Self::LookupOnly)
    /// wherever schemas are owned by CI or a migration step.
    #[default]
    AutoRegister,

    /// Look the schema up without registering it, and fail if it is not there.
    ///
    /// Needs only read access. The failure is a not-found error
    /// ([`is_not_found`](SchemaRegError::is_not_found) is `true`,
    /// [`is_retryable`](SchemaRegError::is_retryable) is `false`), so a producer
    /// that has drifted from the registry stops at startup instead of writing
    /// records nobody registered a schema for.
    ///
    /// Requires the backend to implement
    /// [`lookup_schema`](SchemaRegistryClient::lookup_schema).
    LookupOnly,

    /// Frame with the identifier of the subject's **latest registered version**,
    /// whatever that currently is.
    ///
    /// Matches `use.latest.version=true`. Use it when schemas are evolved
    /// centrally and producers should follow rather than lead — for instance
    /// when the registry adds a field with a default that consumers already
    /// expect.
    ///
    /// Avro, whose binary encoding is not self-describing, is serialised
    /// **with the latest schema**: the encoder's value is resolved into it
    /// (Avro schema resolution — an added field takes its default), exactly as
    /// the Java serializer does. A value the latest schema cannot represent is
    /// an encode error. Validated JSON must satisfy both the local and latest schemas.
    /// Protobuf requires identical source text and no references because
    /// message indexes depend on declaration order. Use LookupOnly for
    /// imported schemas. Opaque bytes remain the caller's responsibility.
    ///
    /// Unlike the other two modes the answer can change, so it is looked up
    /// again once it is older than the builder's `latest_ttl`
    /// ([`DEFAULT_LATEST_TTL`], one minute). `encode` and `prepare` do that; if
    /// the registry is unavailable they keep the version already in use. The
    /// synchronous `try_encode` never fetches, so a producer that only calls
    /// it follows new versions by calling `prepare` from time to time.
    /// [`invalidate_subject`] forces the next lookup immediately.
    ///
    /// [`invalidate_subject`]: crate::AvroSchemaEncoder::invalidate_subject
    UseLatestVersion,

    /// Frame with the latest version whose data-contract metadata carries the
    /// properties set with the builder's `latest_metadata(key, value)` — e.g.
    /// `application.major.version = 2` — so a producer stays on its major
    /// version while minor versions roll out. Matches
    /// `use.latest.with.metadata`; otherwise behaves like
    /// [`UseLatestVersion`](Self::UseLatestVersion), cached per subject.
    UseLatestWithMetadata,
}

impl SchemaResolution {
    /// Whether this mode writes to the registry.
    #[must_use]
    pub fn writes_to_registry(self) -> bool {
        matches!(self, Self::AutoRegister)
    }
}

// ── Framing ───────────────────────────────────────────────────────────────

/// Which Confluent wire-format version an encoder emits.
///
/// The producer chooses; consumers accept either, because
/// [`decode_wire_format`](crate::decode_wire_format) reports a
/// [`SchemaKey`] rather than committing to one.
///
/// This selects the *identifier*, not its *placement*: whether the same bytes
/// travel in front of the payload or in a Kafka header is the encoder's
/// [`SchemaIdPlacement`](crate::SchemaIdPlacement).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum Framing {
    /// Wire format v0: `0x00` + a 4-byte registry-assigned [`SchemaId`].
    ///
    /// **Default.** Understood by every Confluent Platform release, Karapace,
    /// Redpanda, and Apicurio's compatibility API.
    #[default]
    SchemaId,

    /// Wire format v1: `0x01` + a 16-byte [`SchemaGuid`].
    ///
    /// Requires a registry that reports schema GUIDs — Confluent Platform 8 and
    /// newer. Because a GUID is a fingerprint of the schema rather than a
    /// per-registry counter, records framed this way stay readable after a
    /// cluster migration or a cross-region replication that would otherwise
    /// need every prefix rewritten.
    ///
    /// Building on [`SchemaResolution::AutoRegister`] costs one extra
    /// round-trip the first time a subject is seen: registration reports only
    /// the numeric ID, so the GUID is fetched with it. The other two modes get
    /// both identifiers in the response they already make.
    SchemaGuid,
}

impl Framing {
    /// Pick the identifier this framing needs out of what the registry reported.
    fn select(self, resolved: &ResolvedIdentity, subject: &str) -> Result<SchemaKey> {
        match self {
            Self::SchemaId => resolved.id.map(SchemaKey::Id).ok_or_else(|| {
                SchemaRegError::invalid_state(format!(
                    "the registry reported no numeric schema ID for subject '{subject}', \
                     which wire format v0 framing requires"
                ))
            }),
            Self::SchemaGuid => resolved.guid.map(SchemaKey::Guid).ok_or_else(|| {
                SchemaRegError::not_supported(format!(
                    "the registry reported no schema GUID for subject '{subject}'. \
                     Wire format v1 framing needs Confluent Platform 8 or newer; \
                     use Framing::SchemaId against an older registry"
                ))
            }),
        }
    }
}

/// How long a producer following the latest version trusts its last lookup:
/// one minute, the default of Confluent's Java client (`latest.cache.ttl.sec`).
pub const DEFAULT_LATEST_TTL: Duration = Duration::from_secs(60);

// ── Resolution ────────────────────────────────────────────────────────────

/// Whatever identifiers the registry reported for a subject.
#[derive(Debug, Clone, Copy, Default)]
struct ResolvedIdentity {
    id: Option<SchemaId>,
    guid: Option<SchemaGuid>,
}

/// Error handed to coalesced waiters when the leader resolution is cancelled
/// (its task was aborted, or the subject was invalidated mid-flight).
pub(crate) fn subject_resolution_cancelled(subject: &String) -> SchemaRegError {
    SchemaRegError::invalid_state(format!(
        "schema resolution cancelled before completion for subject '{subject}'"
    ))
}

/// The data-contract settings every encoder carries.
#[derive(Debug, Clone)]
pub(crate) struct ContractPolicy {
    pub(crate) rules: RulePolicy,
    /// What the encoder can show a rule.
    pub(crate) records: Records,
    /// Properties selecting the version under
    /// [`SchemaResolution::UseLatestWithMetadata`].
    pub(crate) latest_metadata: Vec<(String, String)>,
    /// How long a latest-version answer is trusted.
    pub(crate) latest_ttl: Duration,
}

impl Default for ContractPolicy {
    fn default() -> Self {
        Self {
            rules: RulePolicy::default(),
            records: Records::Opaque,
            latest_metadata: Vec::new(),
            latest_ttl: DEFAULT_LATEST_TTL,
        }
    }
}

impl ContractPolicy {
    /// The defaults of an encoder that can show a rule `records`.
    #[cfg_attr(
        not(any(feature = "avro", feature = "json", feature = "protobuf")),
        allow(dead_code)
    )]
    pub(crate) fn for_records(records: Records) -> Self {
        Self {
            records,
            ..Self::default()
        }
    }

    /// The refresh age of an encoder's subject cache. An exact schema's
    /// identifier never changes; only "latest" does.
    #[cfg_attr(
        not(any(
            feature = "confluent",
            feature = "avro",
            feature = "json",
            feature = "protobuf"
        )),
        allow(dead_code)
    )]
    pub(crate) fn refresh_age(&self, resolution: SchemaResolution) -> Option<Duration> {
        matches!(
            resolution,
            SchemaResolution::UseLatestVersion | SchemaResolution::UseLatestWithMetadata
        )
        .then_some(self.latest_ttl)
    }

    /// `build()`-time check: metadata selection needs at least one property.
    pub(crate) fn validate(&self, resolution: SchemaResolution) -> Result<()> {
        if resolution == SchemaResolution::UseLatestWithMetadata && self.latest_metadata.is_empty()
        {
            return Err(SchemaRegError::config(
                "SchemaResolution::UseLatestWithMetadata needs at least one \
                 latest_metadata(key, value) on the builder",
            ));
        }
        Ok(())
    }
}

/// Resolve `subject` to the [`SchemaKey`] an encoder should frame with.
///
/// Callers wrap this in their own bounded, coalescing cache; it performs the
/// round-trips unconditionally.
#[cfg(any(feature = "confluent", test))]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_schema_key<C: SchemaRegistryClient>(
    registry: &C,
    resolution: SchemaResolution,
    framing: Framing,
    subject: &str,
    schema: &str,
    schema_type: SchemaType,
    references: &[SchemaReference],
    contract: &ContractPolicy,
) -> Result<SchemaKey> {
    resolve_subject_schema(
        registry,
        resolution,
        framing,
        subject,
        schema,
        schema_type,
        references,
        contract,
    )
    .await
    .map(|resolved| resolved.key)
}

/// What an encoder learns by resolving a subject.
pub(crate) struct ResolvedSubject {
    /// The identifier to frame with.
    pub(crate) key: SchemaKey,
    /// The subject's latest registered schema, under
    /// [`SchemaResolution::UseLatestVersion`]: the schema the frame names,
    /// which an encoder whose wire format is not self-describing (Avro) must
    /// serialise with.
    #[cfg_attr(not(any(feature = "avro", feature = "json")), allow(dead_code))]
    pub(crate) latest: Option<Arc<Schema>>,
    /// The conditions every record must meet.
    #[cfg_attr(
        not(any(feature = "avro", feature = "json", feature = "protobuf")),
        allow(dead_code)
    )]
    pub(crate) rules: CompiledRules,
}

/// Resolve `subject` to its identifier, latest schema and rules.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_subject_schema<C: SchemaRegistryClient>(
    registry: &C,
    resolution: SchemaResolution,
    framing: Framing,
    subject: &str,
    schema: &str,
    schema_type: SchemaType,
    references: &[SchemaReference],
    contract: &ContractPolicy,
) -> Result<ResolvedSubject> {
    let mut latest_schema = None;
    // The schema the frame will name, for its data-contract rules.
    let mut writer: Option<Arc<Schema>> = None;
    let mut resolved = match resolution {
        SchemaResolution::AutoRegister => ResolvedIdentity {
            id: Some(
                registry
                    .register_schema(subject, schema, schema_type, references)
                    .await?,
            ),
            guid: None,
        },
        SchemaResolution::LookupOnly => {
            match registry
                .lookup_schema(subject, schema, schema_type, references)
                .await?
            {
                Some(found) => {
                    let identity = ResolvedIdentity {
                        id: found.id,
                        guid: found.guid,
                    };
                    writer = Some(found);
                    identity
                }
                None => {
                    return Err(SchemaRegError::api(
                        error_code::SCHEMA_NOT_FOUND,
                        format!(
                            "subject '{subject}' has no registered version matching this \
                             encoder's schema, and SchemaResolution::LookupOnly forbids \
                             creating one. Register the schema out of band, or switch to \
                             SchemaResolution::AutoRegister"
                        ),
                    ));
                }
            }
        }
        SchemaResolution::UseLatestVersion | SchemaResolution::UseLatestWithMetadata => {
            let latest = if resolution == SchemaResolution::UseLatestVersion {
                registry.get_latest_schema(subject).await?
            } else {
                registry
                    .get_latest_with_metadata(subject, &contract.latest_metadata)
                    .await?
            };
            if latest.schema_type != schema_type {
                return Err(SchemaRegError::config(format!(
                    "latest schema is {}, expected {schema_type}",
                    latest.schema_type
                )));
            }
            if schema_type == SchemaType::Protobuf
                && (latest.schema.as_ref() != schema
                    || !latest.references.is_empty()
                    || !references.is_empty())
            {
                return Err(SchemaRegError::not_supported(
                    "latest Protobuf schema must have identical source and no references to preserve message indexes. Use LookupOnly for exact lookup",
                ));
            }
            let identity = ResolvedIdentity {
                id: latest.id,
                guid: latest.guid,
            };
            writer = Some(Arc::clone(&latest));
            latest_schema = Some(latest);
            identity
        }
    };

    // v1 framing after an auto-registration: the registration response carries
    // only the numeric ID, so fetch the schema it names to learn the GUID. One
    // extra round-trip per subject, and served from cache when the encoder sits
    // behind `CachedSchemaRegistry`.
    //
    // The same fetch reveals the registered version's data-contract rules, so
    // it also runs whenever rules are enforced.
    let needs_fetch = writer.is_none()
        && ((framing == Framing::SchemaGuid && resolved.guid.is_none())
            || contract.rules == RulePolicy::Enforce);
    if needs_fetch && let Some(id) = resolved.id {
        let fetched = registry.get_schema_by_id(id).await?;
        resolved.guid = resolved.guid.or(fetched.guid);
        writer = Some(fetched);
    }
    let rules = match &writer {
        Some(writer) => {
            contract
                .rules
                .prepare(writer, Some(subject), Direction::Write, contract.records)
                .await?
        }
        None => CompiledRules::default(),
    };

    Ok(ResolvedSubject {
        key: framing.select(&resolved, subject)?,
        latest: latest_schema,
        rules,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    const SCHEMA: &str = r#"{"type":"string"}"#;
    const GUID: SchemaGuid = SchemaGuid::from_bytes([7u8; 16]);

    #[derive(Default)]
    struct Mock {
        registers: AtomicU32,
        lookups: AtomicU32,
        latests: AtomicU32,
        by_id: AtomicU32,
        /// When false, `lookup_schema` answers `Ok(None)`.
        registered: bool,
        /// When true, responses carry a GUID as Confluent Platform 8 does.
        reports_guid: bool,
    }

    impl Mock {
        fn schema(&self, id: u32) -> Arc<Schema> {
            let mut s = Schema::new(id, SchemaType::Avro, SCHEMA);
            if self.reports_guid {
                s.guid = Some(GUID);
            }
            Arc::new(s)
        }
    }

    impl SchemaRegistryClient for Mock {
        async fn get_schema_by_id(&self, id: SchemaId) -> Result<Arc<Schema>> {
            self.by_id.fetch_add(1, Ordering::SeqCst);
            Ok(self.schema(id.as_u32()))
        }
        async fn get_latest_schema(&self, subject: &str) -> Result<Arc<Schema>> {
            self.latests.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::new(
                Arc::unwrap_or_clone(self.schema(9)).with_subject(subject, 3i32),
            ))
        }
        async fn get_schema_by_version(
            &self,
            _: &str,
            _: crate::types::SchemaVersion,
        ) -> Result<Arc<Schema>> {
            unreachable!("not part of resolution")
        }
        async fn register_schema(
            &self,
            _: &str,
            _: &str,
            _: SchemaType,
            _: &[SchemaReference],
        ) -> Result<SchemaId> {
            self.registers.fetch_add(1, Ordering::SeqCst);
            Ok(SchemaId::new(1))
        }
        async fn lookup_schema(
            &self,
            _: &str,
            _: &str,
            _: SchemaType,
            _: &[SchemaReference],
        ) -> Result<Option<Arc<Schema>>> {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            Ok(self.registered.then(|| self.schema(5)))
        }
    }

    async fn resolve(mock: &Mock, r: SchemaResolution, f: Framing) -> Result<SchemaKey> {
        // Ignore rules, so these tests count only identity round-trips; the
        // rule fetch is tested on its own.
        let contract = ContractPolicy {
            rules: RulePolicy::Ignore,
            ..ContractPolicy::default()
        };
        resolve_schema_key(
            mock,
            r,
            f,
            "orders-value",
            SCHEMA,
            SchemaType::Avro,
            &[],
            &contract,
        )
        .await
    }

    #[tokio::test]
    async fn auto_register_is_the_default_and_registers_once() {
        let mock = Mock::default();
        let key = resolve(&mock, SchemaResolution::default(), Framing::default())
            .await
            .unwrap();
        assert_eq!(key, SchemaId::new(1));
        assert_eq!(mock.registers.load(Ordering::SeqCst), 1);
        assert_eq!(mock.lookups.load(Ordering::SeqCst), 0);
        assert!(SchemaResolution::default().writes_to_registry());
    }

    #[tokio::test]
    async fn lookup_only_never_writes() {
        let mock = Mock {
            registered: true,
            ..Mock::default()
        };
        let key = resolve(&mock, SchemaResolution::LookupOnly, Framing::SchemaId)
            .await
            .unwrap();
        assert_eq!(key, SchemaId::new(5));
        assert_eq!(mock.registers.load(Ordering::SeqCst), 0);
        assert!(!SchemaResolution::LookupOnly.writes_to_registry());
    }

    /// The whole point of `LookupOnly`: an unregistered schema must stop the
    /// producer, with an error a retry loop will not spin on.
    #[tokio::test]
    async fn lookup_only_fails_not_found_when_unregistered() {
        let mock = Mock::default();
        let err = resolve(&mock, SchemaResolution::LookupOnly, Framing::SchemaId)
            .await
            .unwrap_err();
        assert!(err.is_not_found(), "{err}");
        assert!(!err.is_retryable(), "{err}");
        assert_eq!(mock.registers.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn use_latest_version_reads_the_subject_head() {
        let mock = Mock::default();
        let key = resolve(&mock, SchemaResolution::UseLatestVersion, Framing::SchemaId)
            .await
            .unwrap();
        assert_eq!(key, SchemaId::new(9));
        assert_eq!(mock.latests.load(Ordering::SeqCst), 1);
        assert_eq!(mock.registers.load(Ordering::SeqCst), 0);
    }

    /// Registration reports only the numeric ID, so v1 framing has to ask for
    /// the GUID separately — exactly once.
    #[tokio::test]
    async fn guid_framing_after_auto_register_fetches_the_guid() {
        let mock = Mock {
            reports_guid: true,
            ..Mock::default()
        };
        let key = resolve(&mock, SchemaResolution::AutoRegister, Framing::SchemaGuid)
            .await
            .unwrap();
        assert_eq!(key, SchemaKey::Guid(GUID));
        assert_eq!(mock.by_id.load(Ordering::SeqCst), 1);
    }

    /// A lookup already carries the GUID, so no follow-up is needed.
    #[tokio::test]
    async fn guid_framing_after_lookup_needs_no_extra_call() {
        let mock = Mock {
            registered: true,
            reports_guid: true,
            ..Mock::default()
        };
        let key = resolve(&mock, SchemaResolution::LookupOnly, Framing::SchemaGuid)
            .await
            .unwrap();
        assert_eq!(key, SchemaKey::Guid(GUID));
        assert_eq!(mock.by_id.load(Ordering::SeqCst), 0);
    }

    /// A pre-Platform-8 registry reports no GUID. That must be a clear
    /// `NotSupported`, not a frame built from a fabricated identifier.
    #[tokio::test]
    async fn guid_framing_against_a_registry_without_guids_is_not_supported() {
        let mock = Mock::default();
        let err = resolve(&mock, SchemaResolution::AutoRegister, Framing::SchemaGuid)
            .await
            .unwrap_err();
        assert!(err.is_not_supported(), "{err}");
        assert!(!err.is_retryable(), "{err}");
    }
}
