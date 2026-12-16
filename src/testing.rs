//! An in-memory schema registry for tests — enabled by the **`testing`**
//! feature.
//!
//! [`InMemoryRegistry`] implements every [`SchemaRegistryClient`] method with
//! Confluent semantics, so producer and consumer code runs offline, in a
//! plain `#[tokio::test]`, against the same encoders and decoders it uses in
//! production. Two things a live registry cannot easily give a test are built
//! in:
//!
//! - **Read-only mode** proves a producer never writes: every mutating call
//!   fails with an authorization error, and [`counters`](InMemoryRegistry::counters)
//!   show exactly what was attempted.
//! - **Failure rehearsal** queues the error a real registry would answer —
//!   throttling, an outage, an incompatible schema — classified by the same
//!   predicates ([`is_retryable`](SchemaRegError::is_retryable),
//!   [`is_not_found`](SchemaRegError::is_not_found), …) as the Confluent
//!   client's.
//!
//! ```toml
//! [dev-dependencies]
//! schemreg = { version = "0.12", features = ["avro", "testing"] }
//! ```
//!
//! ```rust
//! # #[cfg(feature = "avro")]
//! # async fn run() -> schemreg::Result<()> {
//! use schemreg::testing::InMemoryRegistry;
//! use schemreg::{AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget};
//!
//! let registry = InMemoryRegistry::new();
//! let encoder = AvroSchemaEncoder::builder()
//!     .registry(registry.clone())
//!     .schema(r#""string""#)
//!     .build()?;
//! let bytes = encoder.encode("hello", "orders", EncodeTarget::Value, ()).await?;
//!
//! let decoder = AvroSchemaDecoder::new(registry);
//! let text: String = decoder.decode(bytes).await?;
//! assert_eq!(text, "hello");
//! # Ok(())
//! # }
//! ```
//!
//! Not for production: state lives in the process, and nothing is persisted.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::contract::{ContractMetadata, RuleSet};
use crate::error::{Result, SchemaRegError};
use crate::subject::validate_subject;
use crate::traits::SchemaRegistryClient;
use crate::types::{
    CompatibilityLevel, Schema, SchemaGuid, SchemaId, SchemaReference, SchemaType, SchemaVersion,
};

/// One registry operation — a [`SchemaRegistryClient`] method — for
/// [`Counters`] and for scoping [`InMemoryRegistry::fail_next`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Operation {
    /// `get_schema_by_id`.
    GetSchemaById,
    /// `get_schema_by_guid`.
    GetSchemaByGuid,
    /// `get_latest_schema`.
    GetLatestSchema,
    /// `get_latest_with_metadata`.
    GetLatestWithMetadata,
    /// `get_schema_by_version`.
    GetSchemaByVersion,
    /// `register_schema` — mutating.
    RegisterSchema,
    /// `lookup_schema`.
    LookupSchema,
    /// `check_compatibility`.
    CheckCompatibility,
    /// `delete_subject` — mutating.
    DeleteSubject,
    /// `delete_version` — mutating.
    DeleteVersion,
    /// `get_subjects`.
    GetSubjects,
    /// `get_versions`.
    GetVersions,
    /// `get_compatibility`.
    GetCompatibility,
    /// `set_compatibility` — mutating.
    SetCompatibility,
    /// `health_check`.
    HealthCheck,
}

impl Operation {
    /// Whether the operation changes registry state — what read-only mode
    /// refuses and [`Counters::writes`] counts.
    #[must_use]
    pub const fn is_write(self) -> bool {
        matches!(
            self,
            Self::RegisterSchema
                | Self::DeleteSubject
                | Self::DeleteVersion
                | Self::SetCompatibility
        )
    }
}

/// A class of registry failure, answered the way a Confluent registry answers
/// it — so the error carries the same status, error code and predicates as
/// the one the Confluent client would return.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum FailureClass {
    /// HTTP 429, error code 42901 — retryable.
    Throttled,
    /// HTTP 503, error code 50003 — retryable.
    Unavailable,
    /// HTTP 500, error code 50001 — retryable.
    ServerError,
    /// HTTP 404, error code 40401 — `is_not_found`.
    NotFound,
    /// HTTP 401 — `is_auth_error`, permanent.
    Unauthorized,
    /// HTTP 409, error code 40901 — `is_incompatible`, permanent.
    Incompatible,
    /// A transport failure — `is_network_error`, retryable.
    Network,
}

impl FailureClass {
    /// The error this class stands for.
    #[must_use]
    pub fn to_error(self) -> SchemaRegError {
        match self {
            Self::Throttled => SchemaRegError::api_with_status(429, 42901, "rate limit exceeded"),
            Self::Unavailable => {
                SchemaRegError::api_with_status(503, 50003, "error while forwarding the request")
            }
            Self::ServerError => SchemaRegError::api_with_status(500, 50001, "store error"),
            Self::NotFound => SchemaRegError::api_with_status(404, 40401, "subject not found"),
            Self::Unauthorized => SchemaRegError::auth(401, "unauthorized"),
            Self::Incompatible => SchemaRegError::api_with_status(
                409,
                40901,
                "schema being registered is incompatible with an earlier schema",
            ),
            Self::Network => {
                SchemaRegError::network(std::io::Error::other("simulated network failure"))
            }
        }
    }
}

/// A snapshot of how often each operation was called.
///
/// An attempt is counted on entry, before the read-only check or a queued
/// failure, so a refused or failed call still shows up.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Counters {
    attempts: BTreeMap<Operation, u64>,
    successes: BTreeMap<Operation, u64>,
}

impl Counters {
    /// Calls of `operation`, successful or not.
    #[must_use]
    pub fn attempts(&self, operation: Operation) -> u64 {
        self.attempts.get(&operation).copied().unwrap_or(0)
    }

    /// Calls of `operation` that returned `Ok`.
    #[must_use]
    pub fn successes(&self, operation: Operation) -> u64 {
        self.successes.get(&operation).copied().unwrap_or(0)
    }

    /// Successful mutating calls — registrations, deletions, compatibility
    /// changes. Zero proves a producer never wrote.
    #[must_use]
    pub fn writes(&self) -> u64 {
        self.successes
            .iter()
            .filter(|(op, _)| op.is_write())
            .map(|(_, n)| n)
            .sum()
    }

    /// Calls of any operation.
    #[must_use]
    pub fn total_attempts(&self) -> u64 {
        self.attempts.values().sum()
    }
}

#[derive(Debug)]
struct Content {
    schema_type: SchemaType,
    text: Arc<str>,
    references: Vec<SchemaReference>,
    guid: SchemaGuid,
    metadata: Option<Arc<ContractMetadata>>,
    rule_set: Option<Arc<RuleSet>>,
}

#[derive(Debug, Clone, Copy)]
struct VersionEntry {
    version: i32,
    id: u32,
    deleted: bool,
}

#[derive(Debug, Default)]
struct SubjectState {
    versions: Vec<VersionEntry>,
    compatibility: Option<CompatibilityLevel>,
}

impl SubjectState {
    fn live(&self) -> impl Iterator<Item = &VersionEntry> {
        self.versions.iter().filter(|v| !v.deleted)
    }
}

/// Type, text, references and contract — identical content shares one id.
type ContentKey = (SchemaType, Arc<str>, Vec<(String, String, i32)>, String);

#[derive(Debug, Default)]
struct State {
    contents: Vec<Content>,
    by_content: HashMap<ContentKey, u32>,
    subjects: BTreeMap<String, SubjectState>,
    read_only: bool,
    guids: bool,
    counters: Counters,
    failures: VecDeque<(Option<Operation>, SchemaRegError)>,
    verdicts: HashMap<String, bool>,
}

/// Confluent's 40401.
fn subject_not_found(subject: &str) -> SchemaRegError {
    SchemaRegError::api_with_status(404, 40401, format!("subject '{subject}' not found"))
}

/// Confluent's 40402.
fn version_not_found(subject: &str, version: SchemaVersion) -> SchemaRegError {
    SchemaRegError::api_with_status(
        404,
        40402,
        format!("version {version} not found under subject '{subject}'"),
    )
}

/// Confluent's 40403.
fn schema_not_found(what: impl std::fmt::Display) -> SchemaRegError {
    SchemaRegError::api_with_status(404, 40403, format!("schema {what} not found"))
}

/// A schema version's data contract, as registered.
#[derive(Debug, Clone, Copy, Default)]
struct Contract<'a> {
    metadata: Option<&'a ContractMetadata>,
    rule_set: Option<&'a RuleSet>,
}

fn content_key(
    schema_type: SchemaType,
    text: &str,
    references: &[SchemaReference],
    contract: Contract<'_>,
) -> ContentKey {
    (
        schema_type,
        Arc::from(text),
        references
            .iter()
            .map(|r| (r.name.clone(), r.subject.clone(), r.version.as_i32()))
            .collect(),
        // The derived Debug output is deterministic: every map is a BTreeMap.
        format!("{:?}{:?}", contract.metadata, contract.rule_set),
    )
}

impl State {
    fn schema(&self, id: u32) -> Option<Schema> {
        let content = self
            .contents
            .get(usize::try_from(id).ok()?.checked_sub(1)?)?;
        let mut schema = Schema::new(
            SchemaId::new(id),
            content.schema_type,
            Arc::clone(&content.text),
        )
        .with_references(content.references.clone());
        schema.metadata.clone_from(&content.metadata);
        schema.rule_set.clone_from(&content.rule_set);
        if self.guids {
            schema = schema.with_guid(content.guid);
        }
        Some(schema)
    }

    fn subject_schema(&self, subject: &str, entry: VersionEntry) -> Option<Arc<Schema>> {
        self.schema(entry.id)
            .map(|s| Arc::new(s.with_subject(subject, SchemaVersion::new(entry.version))))
    }

    fn live_subject(&self, subject: &str) -> Result<&SubjectState> {
        self.subjects
            .get(subject)
            .filter(|s| s.live().next().is_some())
            .ok_or_else(|| subject_not_found(subject))
    }

    /// The id for this content, assigned on first sight; identical content
    /// shares one id and one GUID across subjects.
    fn intern(
        &mut self,
        schema_type: SchemaType,
        text: &str,
        refs: &[SchemaReference],
        contract: Contract<'_>,
    ) -> u32 {
        let key = content_key(schema_type, text, refs, contract);
        if let Some(&id) = self.by_content.get(&key) {
            return id;
        }
        let id = u32::try_from(self.contents.len() + 1).unwrap_or(u32::MAX);
        let mut guid = [0u8; 16];
        guid[..4].copy_from_slice(b"schm");
        guid[12..].copy_from_slice(&id.to_be_bytes());
        // Version 4, RFC 4122 variant: a well-formed UUID.
        guid[6] = 0x40 | (guid[6] & 0x0f);
        guid[8] = 0x80 | (guid[8] & 0x3f);
        self.contents.push(Content {
            schema_type,
            text: Arc::from(text),
            references: refs.to_vec(),
            guid: SchemaGuid::from_bytes(guid),
            metadata: contract.metadata.cloned().map(Arc::new),
            rule_set: contract.rule_set.cloned().map(Arc::new),
        });
        self.by_content.insert(key, id);
        id
    }

    /// Whether content `id` has this type, text and references, whatever
    /// its contract — what a lookup compares.
    fn same_schema(
        &self,
        id: u32,
        schema_type: SchemaType,
        text: &str,
        refs: &[SchemaReference],
    ) -> bool {
        let Some(c) = usize::try_from(id)
            .ok()
            .and_then(|i| i.checked_sub(1))
            .and_then(|i| self.contents.get(i))
        else {
            return false;
        };
        c.schema_type == schema_type && c.text.as_ref() == text && c.references == refs
    }

    /// The latest live version of `subject` whose metadata has every property.
    fn latest_with(&self, subject: &str, wanted: &[(String, String)]) -> Option<VersionEntry> {
        let state = self.subjects.get(subject)?;
        state
            .live()
            .filter(|v| {
                let props = self
                    .contents
                    .get(v.id as usize - 1)
                    .and_then(|c| c.metadata.as_deref())
                    .map(|m| &m.properties);
                wanted
                    .iter()
                    .all(|(k, val)| props.and_then(|p| p.get(k)) == Some(val))
            })
            .max_by_key(|v| v.version)
            .copied()
    }
}

/// An in-memory, Confluent-semantics schema registry for tests.
///
/// Cheap to clone; clones share state, so hand one clone to the code under
/// test and keep another to inspect and script it. See the
/// [module documentation](self).
#[derive(Debug, Clone, Default)]
pub struct InMemoryRegistry {
    state: Arc<Mutex<State>>,
}

impl InMemoryRegistry {
    /// An empty, writable registry that issues schema GUIDs.
    #[must_use]
    pub fn new() -> Self {
        Self::builder().build()
    }

    /// A builder to preload schemas and choose the mode.
    #[must_use]
    pub fn builder() -> InMemoryRegistryBuilder {
        InMemoryRegistryBuilder {
            schemas: Vec::new(),
            read_only: false,
            guids: true,
        }
    }

    /// A snapshot of the per-operation call counts.
    #[must_use]
    pub fn counters(&self) -> Counters {
        self.state.lock().counters.clone()
    }

    /// Make the next call of `operation` — of any operation, with `None` —
    /// fail with `class`. Queued failures are consumed first in, first out,
    /// each by the first call it matches.
    pub fn fail_next(&self, class: FailureClass, operation: Option<Operation>) {
        self.fail_next_with(class.to_error(), operation);
    }

    /// [`fail_next`](Self::fail_next) with an error of your own. Unlike a
    /// [`FailureClass`], nothing guarantees it looks like a real registry's.
    pub fn fail_next_with(&self, error: SchemaRegError, operation: Option<Operation>) {
        self.state.lock().failures.push_back((operation, error));
    }

    /// Refuse (or allow again) every mutating operation, with an
    /// authorization error that is not retryable.
    pub fn set_read_only(&self, read_only: bool) {
        self.state.lock().read_only = read_only;
    }

    /// The answer `check_compatibility` gives for `subject` (default: `true`).
    pub fn set_compatibility_verdict(&self, subject: &str, compatible: bool) {
        self.state
            .lock()
            .verdicts
            .insert(subject.to_owned(), compatible);
    }

    /// Register a schema with its data contract, as
    /// `ConfluentSchemaRegistry::register_schema_with_contract` does; counted
    /// as [`Operation::RegisterSchema`].
    ///
    /// # Errors
    ///
    /// As `register_schema`.
    pub fn register_schema_with_contract(
        &self,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        references: &[SchemaReference],
        metadata: Option<&ContractMetadata>,
        rule_set: Option<&RuleSet>,
    ) -> Result<SchemaId> {
        self.call(Operation::RegisterSchema, |s| {
            register(
                s,
                subject,
                schema,
                schema_type,
                references,
                Contract { metadata, rule_set },
            )
        })
    }

    /// Count the call, then apply a queued failure and the read-only check.
    fn enter(&self, operation: Operation) -> Result<parking_lot::MutexGuard<'_, State>> {
        let mut state = self.state.lock();
        *state.counters.attempts.entry(operation).or_default() += 1;
        if let Some(i) = state
            .failures
            .iter()
            .position(|(op, _)| op.is_none_or(|op| op == operation))
            && let Some((_, error)) = state.failures.remove(i)
        {
            return Err(error);
        }
        if operation.is_write() && state.read_only {
            return Err(SchemaRegError::auth(
                403,
                format!("read-only registry refuses {operation:?}"),
            ));
        }
        Ok(state)
    }

    /// Run `body` as `operation`, counting a success.
    fn call<T>(
        &self,
        operation: Operation,
        body: impl FnOnce(&mut State) -> Result<T>,
    ) -> Result<T> {
        let mut state = self.enter(operation)?;
        let result = body(&mut state);
        if result.is_ok() {
            *state.counters.successes.entry(operation).or_default() += 1;
        }
        result
    }
}

fn register(
    state: &mut State,
    subject: &str,
    schema: &str,
    schema_type: SchemaType,
    references: &[SchemaReference],
    contract: Contract<'_>,
) -> Result<SchemaId> {
    validate_subject(subject)?;
    for reference in references {
        let found = state
            .subjects
            .get(&reference.subject)
            .and_then(|s| s.live().find(|v| v.version == reference.version.as_i32()));
        if found.is_none() {
            return Err(SchemaRegError::api_with_status(
                422,
                42201,
                format!(
                    "reference '{}' names {} version {}, which is not registered",
                    reference.name, reference.subject, reference.version
                ),
            ));
        }
    }
    // Like Confluent, a version registered without a contract inherits the
    // previous version's — rules cannot be shed by leaving them out.
    let inherited = if contract.metadata.is_none() && contract.rule_set.is_none() {
        state
            .subjects
            .get(subject)
            .and_then(|st| st.live().max_by_key(|v| v.version).copied())
            .and_then(|v| state.contents.get(v.id as usize - 1))
            .map(|c| (c.metadata.clone(), c.rule_set.clone()))
    } else {
        None
    };
    let contract = match &inherited {
        Some((metadata, rule_set)) => Contract {
            metadata: metadata.as_deref(),
            rule_set: rule_set.as_deref(),
        },
        None => contract,
    };
    let id = state.intern(schema_type, schema, references, contract);
    let entry = state.subjects.entry(subject.to_owned()).or_default();
    if !entry.live().any(|v| v.id == id) {
        let version = entry.versions.iter().map(|v| v.version).max().unwrap_or(0) + 1;
        entry.versions.push(VersionEntry {
            version,
            id,
            deleted: false,
        });
    }
    Ok(SchemaId::new(id))
}

impl SchemaRegistryClient for InMemoryRegistry {
    async fn get_schema_by_id(&self, id: SchemaId) -> Result<Arc<Schema>> {
        self.call(Operation::GetSchemaById, |s| {
            s.schema(id.as_u32())
                .map(Arc::new)
                .ok_or_else(|| schema_not_found(id))
        })
    }

    async fn get_schema_by_guid(&self, guid: SchemaGuid) -> Result<Arc<Schema>> {
        self.call(Operation::GetSchemaByGuid, |s| {
            if !s.guids {
                return Err(SchemaRegError::not_supported(
                    "this in-memory registry was built without schema GUIDs",
                ));
            }
            let id = s
                .contents
                .iter()
                .position(|c| c.guid == guid)
                .ok_or_else(|| schema_not_found(guid))?;
            let schema = s
                .schema(u32::try_from(id + 1).unwrap_or(u32::MAX))
                .ok_or_else(|| schema_not_found(guid))?;
            // A GUID lookup reports no numeric ID, as on Confluent.
            let mut schema = schema;
            schema.id = None;
            Ok(Arc::new(schema))
        })
    }

    async fn get_latest_schema(&self, subject: &str) -> Result<Arc<Schema>> {
        self.call(Operation::GetLatestSchema, |s| {
            let entry = *s
                .live_subject(subject)?
                .live()
                .max_by_key(|v| v.version)
                .ok_or_else(|| subject_not_found(subject))?;
            s.subject_schema(subject, entry)
                .ok_or_else(|| subject_not_found(subject))
        })
    }

    async fn get_latest_with_metadata(
        &self,
        subject: &str,
        metadata: &[(String, String)],
    ) -> Result<Arc<Schema>> {
        self.call(Operation::GetLatestWithMetadata, |s| {
            s.live_subject(subject)?;
            let entry = s
                .latest_with(subject, metadata)
                .ok_or_else(|| version_not_found(subject, SchemaVersion::new(-1)))?;
            s.subject_schema(subject, entry)
                .ok_or_else(|| subject_not_found(subject))
        })
    }

    async fn get_schema_by_version(
        &self,
        subject: &str,
        version: SchemaVersion,
    ) -> Result<Arc<Schema>> {
        self.call(Operation::GetSchemaByVersion, |s| {
            let state = s.live_subject(subject)?;
            let entry = if version.as_i32() == -1 {
                state.live().max_by_key(|v| v.version)
            } else {
                state.live().find(|v| v.version == version.as_i32())
            };
            let entry = *entry.ok_or_else(|| version_not_found(subject, version))?;
            s.subject_schema(subject, entry)
                .ok_or_else(|| version_not_found(subject, version))
        })
    }

    async fn register_schema(
        &self,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        references: &[SchemaReference],
    ) -> Result<SchemaId> {
        self.call(Operation::RegisterSchema, |s| {
            register(
                s,
                subject,
                schema,
                schema_type,
                references,
                Contract::default(),
            )
        })
    }

    async fn lookup_schema(
        &self,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        references: &[SchemaReference],
    ) -> Result<Option<Arc<Schema>>> {
        self.call(Operation::LookupSchema, |s| {
            validate_subject(subject)?;
            let Some(entry) = s.subjects.get(subject).and_then(|st| {
                st.live()
                    .filter(|v| s.same_schema(v.id, schema_type, schema, references))
                    .max_by_key(|v| v.version)
                    .copied()
            }) else {
                return Ok(None);
            };
            Ok(s.subject_schema(subject, entry))
        })
    }

    async fn check_compatibility(
        &self,
        subject: &str,
        _schema: &str,
        _schema_type: SchemaType,
        _references: &[SchemaReference],
    ) -> Result<bool> {
        self.call(Operation::CheckCompatibility, |s| {
            validate_subject(subject)?;
            Ok(s.verdicts.get(subject).copied().unwrap_or(true))
        })
    }

    async fn delete_subject(&self, subject: &str, permanent: bool) -> Result<Vec<SchemaVersion>> {
        self.call(Operation::DeleteSubject, |s| {
            validate_subject(subject)?;
            let state = s
                .subjects
                .get_mut(subject)
                .filter(|st| !st.versions.is_empty())
                .ok_or_else(|| subject_not_found(subject))?;
            if permanent {
                if state.live().next().is_some() {
                    return Err(SchemaRegError::api_with_status(
                        404,
                        40405,
                        format!("subject '{subject}' was not deleted first before being permanently deleted"),
                    ));
                }
                let versions = state
                    .versions
                    .iter()
                    .map(|v| SchemaVersion::new(v.version))
                    .collect();
                s.subjects.remove(subject);
                return Ok(versions);
            }
            if state.live().next().is_none() {
                return Err(subject_not_found(subject));
            }
            let mut deleted = Vec::new();
            for v in state.versions.iter_mut().filter(|v| !v.deleted) {
                v.deleted = true;
                deleted.push(SchemaVersion::new(v.version));
            }
            Ok(deleted)
        })
    }

    async fn delete_version(
        &self,
        subject: &str,
        version: SchemaVersion,
        permanent: bool,
    ) -> Result<SchemaVersion> {
        self.call(Operation::DeleteVersion, |s| {
            validate_subject(subject)?;
            let state = s
                .subjects
                .get_mut(subject)
                .ok_or_else(|| subject_not_found(subject))?;
            let index = state
                .versions
                .iter()
                .position(|v| v.version == version.as_i32())
                .ok_or_else(|| version_not_found(subject, version))?;
            if permanent {
                if !state.versions[index].deleted {
                    return Err(SchemaRegError::api_with_status(
                        404,
                        40407,
                        format!("version {version} of subject '{subject}' was not deleted first before being permanently deleted"),
                    ));
                }
                state.versions.remove(index);
                if state.versions.is_empty() {
                    s.subjects.remove(subject);
                }
                return Ok(version);
            }
            if state.versions[index].deleted {
                return Err(version_not_found(subject, version));
            }
            state.versions[index].deleted = true;
            Ok(version)
        })
    }

    async fn get_subjects(&self) -> Result<Vec<String>> {
        self.call(Operation::GetSubjects, |s| {
            Ok(s.subjects
                .iter()
                .filter(|(_, st)| st.live().next().is_some())
                .map(|(name, _)| name.clone())
                .collect())
        })
    }

    async fn get_versions(&self, subject: &str) -> Result<Vec<SchemaVersion>> {
        self.call(Operation::GetVersions, |s| {
            Ok(s.live_subject(subject)?
                .live()
                .map(|v| SchemaVersion::new(v.version))
                .collect())
        })
    }

    async fn get_compatibility(&self, subject: &str) -> Result<CompatibilityLevel> {
        self.call(Operation::GetCompatibility, |s| {
            validate_subject(subject)?;
            Ok(s.subjects
                .get(subject)
                .and_then(|st| st.compatibility)
                .unwrap_or(CompatibilityLevel::Backward))
        })
    }

    async fn set_compatibility(&self, subject: &str, level: CompatibilityLevel) -> Result<()> {
        self.call(Operation::SetCompatibility, |s| {
            validate_subject(subject)?;
            s.subjects
                .entry(subject.to_owned())
                .or_default()
                .compatibility = Some(level);
            Ok(())
        })
    }

    async fn health_check(&self) -> Result<()> {
        self.call(Operation::HealthCheck, |_| Ok(()))
    }
}

#[derive(Debug)]
struct Preload {
    subject: String,
    schema: String,
    schema_type: SchemaType,
    references: Vec<SchemaReference>,
    metadata: Option<ContractMetadata>,
    rule_set: Option<RuleSet>,
}

/// Builder for [`InMemoryRegistry`].
#[derive(Debug)]
pub struct InMemoryRegistryBuilder {
    schemas: Vec<Preload>,
    read_only: bool,
    guids: bool,
}

impl InMemoryRegistryBuilder {
    /// Preload `schema` under `subject` — the next version, as if registered.
    /// Preloading works in read-only mode and counts as no call.
    #[must_use]
    pub fn schema(
        self,
        subject: impl Into<String>,
        schema: impl Into<String>,
        schema_type: SchemaType,
    ) -> Self {
        self.schema_with_references(subject, schema, schema_type, Vec::new())
    }

    /// [`schema`](Self::schema) with references to schemas preloaded before it.
    #[must_use]
    pub fn schema_with_references(
        mut self,
        subject: impl Into<String>,
        schema: impl Into<String>,
        schema_type: SchemaType,
        references: Vec<SchemaReference>,
    ) -> Self {
        self.schemas.push(Preload {
            subject: subject.into(),
            schema: schema.into(),
            schema_type,
            references,
            metadata: None,
            rule_set: None,
        });
        self
    }

    /// [`schema`](Self::schema) with a data contract: metadata, rules, or both.
    #[must_use]
    pub fn schema_with_contract(
        mut self,
        subject: impl Into<String>,
        schema: impl Into<String>,
        schema_type: SchemaType,
        metadata: Option<ContractMetadata>,
        rule_set: Option<RuleSet>,
    ) -> Self {
        self.schemas.push(Preload {
            subject: subject.into(),
            schema: schema.into(),
            schema_type,
            references: Vec::new(),
            metadata,
            rule_set,
        });
        self
    }

    /// Start in read-only mode (default: writable).
    #[must_use]
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Issue schema GUIDs (default: on). Off behaves like a registry older
    /// than Confluent Platform 8: GUID lookups are `NotSupported`.
    #[must_use]
    pub fn guids(mut self, guids: bool) -> Self {
        self.guids = guids;
        self
    }

    /// Build the registry, preloading in order. Ids are assigned from 1.
    ///
    /// # Panics
    ///
    /// Never; a preloaded schema with an invalid subject or a dangling
    /// reference is a programming error in the test and fails the first
    /// lookup of that subject instead.
    #[must_use]
    pub fn build(self) -> InMemoryRegistry {
        let mut state = State {
            guids: self.guids,
            ..State::default()
        };
        for Preload {
            subject,
            schema,
            schema_type,
            references,
            metadata,
            rule_set,
        } in &self.schemas
        {
            // An invalid preload leaves the subject absent; its first lookup
            // answers not-found, which points straight at the fixture.
            let _ = register(
                &mut state,
                subject,
                schema,
                *schema_type,
                references,
                Contract {
                    metadata: metadata.as_ref(),
                    rule_set: rule_set.as_ref(),
                },
            );
        }
        state.read_only = self.read_only;
        InMemoryRegistry {
            state: Arc::new(Mutex::new(state)),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn identical_content_shares_an_id_across_subjects() {
        let r = InMemoryRegistry::new();
        let a = r
            .register_schema("a", "\"string\"", SchemaType::Avro, &[])
            .await
            .unwrap();
        let b = r
            .register_schema("b", "\"string\"", SchemaType::Avro, &[])
            .await
            .unwrap();
        let again = r
            .register_schema("a", "\"string\"", SchemaType::Avro, &[])
            .await
            .unwrap();
        assert_eq!(
            (a, b, again),
            (SchemaId::new(1), SchemaId::new(1), SchemaId::new(1))
        );
        assert_eq!(
            r.get_versions("a").await.unwrap(),
            vec![SchemaVersion::new(1)]
        );
        assert_eq!(r.counters().writes(), 3);
    }

    #[tokio::test]
    async fn read_only_refuses_writes_without_retry() {
        let r = InMemoryRegistry::builder()
            .schema("s", "\"long\"", SchemaType::Avro)
            .read_only(true)
            .build();
        let err = r
            .register_schema("s", "\"int\"", SchemaType::Avro, &[])
            .await
            .unwrap_err();
        assert!(err.is_auth_error() && !err.is_retryable(), "{err}");
        assert_eq!(r.counters().attempts(Operation::RegisterSchema), 1);
        assert_eq!(r.counters().writes(), 0);
        assert_eq!(
            r.get_latest_schema("s").await.unwrap().schema.as_ref(),
            "\"long\""
        );
    }

    #[tokio::test]
    async fn queued_failure_is_consumed_once_by_its_operation() {
        let r = InMemoryRegistry::new();
        r.fail_next(FailureClass::Throttled, Some(Operation::RegisterSchema));
        assert!(r.health_check().await.is_ok());
        let err = r
            .register_schema("s", "1", SchemaType::Json, &[])
            .await
            .unwrap_err();
        assert!(err.is_retryable(), "{err}");
        assert!(
            r.register_schema("s", "1", SchemaType::Json, &[])
                .await
                .is_ok()
        );
    }
}
