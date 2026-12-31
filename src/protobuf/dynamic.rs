//! Decoding Protobuf records with nothing but the registered schema.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use prost_reflect::{DynamicMessage, FileDescriptor, MessageDescriptor};
use protox::file::{ChainFileResolver, File, FileResolver, GoogleFileResolver};

use super::{fetch_writer, protobuf_schema_lookup_cancelled};
use crate::cache::DEFAULT_CACHE_CAPACITY;
use crate::cache_inner::InMemoryCache;
use crate::contract::Records;
use crate::error::{Result, SchemaRegError};
use crate::rules::CompiledRules;
use crate::traits::SchemaRegistryClient;
use crate::types::{SchemaKey, SchemaReference};
use crate::wire::{WireRecord, unframe};

/// Name the root schema compiles under. Registries store no file name for it.
const ROOT: &str = "schemreg-root.proto";
/// Bounds on the import closure, as for Avro and JSON references.
const MAX_REFERENCE_DEPTH: usize = 32;
const MAX_REFERENCES: usize = 256;

/// Decodes any Protobuf record into a [`DynamicMessage`], compiling the
/// message type from the registered `.proto` source and everything it imports.
///
/// Use it where message types are not known at build time: a topic browser, a
/// sink connector, a debugging tool. An application with generated types wants
/// [`ProtobufSchemaDecoder`](crate::ProtobufSchemaDecoder), which is faster
/// and typed.
///
/// Imports resolve from the schema's registry references by
/// [`name`](crate::SchemaReference::name), then from
/// [`dependencies`](DynamicProtobufDecoderBuilder::dependencies), then from
/// the bundled `google/protobuf/*.proto`. Nothing is read from disk or fetched
/// from elsewhere. Each schema is compiled once and cached.
///
/// ```rust,no_run
/// # async fn f<C: schemreg::SchemaRegistryClient>(registry: C, bytes: bytes::Bytes) -> schemreg::Result<()> {
/// use schemreg::DynamicProtobufDecoder;
///
/// let decoder = DynamicProtobufDecoder::new(registry);
/// let message = decoder.decode(bytes).await?;
/// println!("{}: {message}", message.descriptor().full_name());
/// # use schemreg::protobuf::prost_reflect::ReflectMessage; Ok(()) }
/// ```
pub struct DynamicProtobufDecoder<C> {
    registry: C,
    rules: crate::RulePolicy,
    dependencies: Arc<HashMap<String, String>>,
    schema_cache: InMemoryCache<SchemaKey, Writer>,
}

impl<C> std::fmt::Debug for DynamicProtobufDecoder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicProtobufDecoder")
            .field("rules", &self.rules)
            .field("dependencies", &self.dependencies.len())
            .field("cached_schemas", &self.schema_cache.len())
            .finish_non_exhaustive()
    }
}

impl<C: SchemaRegistryClient> DynamicProtobufDecoder<C> {
    /// A decoder with every default.
    pub fn new(registry: C) -> Self {
        Self::with(
            registry,
            crate::RulePolicy::Enforce,
            HashMap::new(),
            DEFAULT_CACHE_CAPACITY,
        )
    }

    /// Create a builder for `DynamicProtobufDecoder`.
    pub fn builder() -> DynamicProtobufDecoderBuilder<C> {
        DynamicProtobufDecoderBuilder {
            registry: None,
            rules: crate::RulePolicy::Enforce,
            dependencies: HashMap::new(),
            cache_capacity: DEFAULT_CACHE_CAPACITY,
        }
    }

    fn with(
        registry: C,
        rules: crate::RulePolicy,
        dependencies: HashMap<String, String>,
        capacity: usize,
    ) -> Self {
        Self {
            registry,
            rules,
            dependencies: Arc::new(dependencies),
            schema_cache: InMemoryCache::new(
                Some(capacity.max(1)),
                protobuf_schema_lookup_cancelled,
            )
            .named("protobuf.dynamic.schema"),
        }
    }

    /// Number of compiled schemas currently cached.
    pub fn cache_len(&self) -> usize {
        self.schema_cache.len()
    }

    /// Hit, miss, eviction and fill counters of the compiled-schema cache; see
    /// [`CacheStats`](crate::CacheStats).
    #[must_use]
    pub fn stats(&self) -> crate::CacheStats {
        self.schema_cache.stats()
    }

    /// Drop every cached compiled schema.
    pub fn clear_cache(&self) {
        self.schema_cache.clear();
    }

    async fn writer(&self, key: SchemaKey) -> Result<Arc<Writer>> {
        self.schema_cache
            .get_or_fetch(key, || async move {
                let (schema, rules) =
                    fetch_writer(&self.registry, key, self.rules, Records::Protobuf).await?;
                let mut imports = HashMap::new();
                collect_imports(
                    &self.registry,
                    &schema.references,
                    0,
                    &mut HashSet::new(),
                    &mut imports,
                )
                .await?;
                for (name, source) in self.dependencies.iter() {
                    imports
                        .entry(name.clone())
                        .or_insert_with(|| source.clone());
                }
                imports.insert(ROOT.to_string(), schema.schema.to_string());
                let file = compile(imports)?;
                rules.check_protobuf_types(file.messages())?;
                Ok(Arc::new(Writer { file, rules }))
            })
            .await
    }

    /// Fetch and compile the schema for `key` now, so that
    /// [`try_decode`](Self::try_decode) can decode records naming it.
    ///
    /// # Errors
    ///
    /// As [`decode`](Self::decode), minus the record itself.
    #[tracing::instrument(name = "schemreg.prepare", level = "debug", skip_all, fields(schemreg.codec = "protobuf-dynamic"))]
    pub async fn prepare(&self, key: impl Into<SchemaKey>) -> Result<()> {
        self.writer(key.into()).await.map(drop)
    }

    /// The descriptor of the message `full_name` (`package.Message`) in the
    /// schema registered under `key`, to build a [`DynamicMessage`] for
    /// [`ProtobufSchemaEncoder`](crate::ProtobufSchemaEncoder) without
    /// generated types.
    ///
    /// ```rust,no_run
    /// # async fn f<C: schemreg::SchemaRegistryClient + Clone>(registry: C) -> Result<(), Box<dyn std::error::Error>> {
    /// use schemreg::protobuf::prost_reflect::{DynamicMessage, Value};
    /// use schemreg::{DynamicProtobufDecoder, EncodeTarget, ProtobufSchemaEncoder, SchemaResolution};
    ///
    /// let schema = registry.get_latest_schema("orders-value").await?;
    /// let key = schema.id.ok_or("the registry reported no ID")?;
    /// let order = DynamicProtobufDecoder::new(registry.clone())
    ///     .message_descriptor(key, "shop.Order")
    ///     .await?;
    ///
    /// let mut message = DynamicMessage::new(order.clone());
    /// message.set_field_by_name("id", Value::String("order-1".into()));
    ///
    /// let encoder = ProtobufSchemaEncoder::builder()
    ///     .registry(registry)
    ///     .schema(&*schema.schema)
    ///     .references(schema.references.clone())
    ///     .descriptor(order)
    ///     .resolution(SchemaResolution::LookupOnly)
    ///     .build()?;
    /// let payload = encoder.encode(&message, "orders", EncodeTarget::Value, ()).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// To fill the message from JSON, enable the `serde` feature of
    /// `prost-reflect` in your own manifest.
    ///
    /// # Errors
    ///
    /// The schema cannot be fetched or compiled, its read rules are refused, or
    /// it defines no such message. Messages of imported files do not count:
    /// a record cannot name them.
    pub async fn message_descriptor(
        &self,
        key: impl Into<SchemaKey>,
        full_name: &str,
    ) -> Result<MessageDescriptor> {
        let key = key.into();
        let writer = self.writer(key).await?;
        let file = &writer.file;
        file.parent_pool()
            .get_message_by_name(full_name)
            .filter(|message| message.parent_file() == *file)
            .ok_or_else(|| {
                SchemaRegError::config(format!("schema {key} defines no message '{full_name}'"))
            })
    }

    /// Decode a record into the message type its framing names.
    ///
    /// # Errors
    ///
    /// The framing is invalid, the schema or an import cannot be fetched or
    /// compiled, its rules are refused, the message-index path names no
    /// message in it, or the payload does not decode.
    pub async fn decode(&self, record: impl Into<WireRecord>) -> Result<DynamicMessage> {
        let unframed = unframe(&record.into(), true)?;
        let writer = self.writer(unframed.key).await?;
        writer.read(
            &unframed.message_indexes.unwrap_or_default(),
            unframed.payload,
        )
    }

    /// [`decode`](Self::decode), synchronously, from the schema cache only.
    ///
    /// # Errors
    ///
    /// [`SchemaRegError::NotCached`] on a cold schema; otherwise as
    /// [`decode`](Self::decode).
    pub fn try_decode(&self, record: impl Into<WireRecord>) -> Result<DynamicMessage> {
        let unframed = unframe(&record.into(), true)?;
        let writer = self
            .schema_cache
            .get(&unframed.key)
            .ok_or_else(|| SchemaRegError::schema_not_cached(unframed.key))?;
        writer.read(
            &unframed.message_indexes.unwrap_or_default(),
            unframed.payload,
        )
    }
}

/// A compiled writer schema and the rules to run on what it wrote.
struct Writer {
    file: FileDescriptor,
    rules: CompiledRules,
}

impl Writer {
    fn read(&self, path: &[u32], payload: bytes::Bytes) -> Result<DynamicMessage> {
        let descriptor = message_at(&self.file, path).ok_or_else(|| {
            SchemaRegError::wire_format(format!(
                "message-index path {path:?} names no message in the registered schema"
            ))
        })?;
        let message = DynamicMessage::decode(descriptor, payload).map_err(|e| {
            SchemaRegError::wire_format(format!("Protobuf deserialization failed: {e}"))
        })?;
        self.rules.check_protobuf(&message)?;
        Ok(message)
    }
}

/// The message at a Confluent message-index path: positions among the file's
/// messages, then among each message's nested types.
fn message_at(file: &FileDescriptor, path: &[u32]) -> Option<MessageDescriptor> {
    let (first, rest) = path.split_first()?;
    let mut message = file.messages().nth(*first as usize)?;
    for index in rest {
        let nested = message.child_messages().nth(*index as usize)?;
        message = nested;
    }
    Some(message)
}

async fn collect_imports<C: SchemaRegistryClient>(
    registry: &C,
    references: &[SchemaReference],
    depth: usize,
    visited: &mut HashSet<(String, i32)>,
    out: &mut HashMap<String, String>,
) -> Result<()> {
    if references.is_empty() {
        return Ok(());
    }
    if depth >= MAX_REFERENCE_DEPTH {
        return Err(SchemaRegError::config(format!(
            "Protobuf imports nest deeper than {MAX_REFERENCE_DEPTH} levels; \
             the registry likely contains a reference cycle"
        )));
    }
    for reference in references {
        // One subject can be imported under two names, so a repeat still
        // records its name; only the walk below it is skipped.
        let first_visit = visited.insert((reference.subject.clone(), reference.version.as_i32()));
        if visited.len() > MAX_REFERENCES || out.len() > MAX_REFERENCES {
            return Err(SchemaRegError::config(format!(
                "Protobuf schema imports more than {MAX_REFERENCES} schemas"
            )));
        }
        if !first_visit && out.contains_key(&reference.name) {
            continue;
        }
        let imported = registry
            .get_schema_by_version(&reference.subject, reference.version)
            .await?;
        if let Some(existing) = out.get(&reference.name) {
            if existing.as_str() != &*imported.schema {
                return Err(SchemaRegError::config(format!(
                    "two different schemas are referenced under the import name '{}'",
                    reference.name
                )));
            }
        } else {
            out.insert(reference.name.clone(), imported.schema.to_string());
        }
        if first_visit {
            Box::pin(collect_imports(
                registry,
                &imported.references,
                depth + 1,
                visited,
                out,
            ))
            .await?;
        }
    }
    Ok(())
}

/// Serves imports from memory only.
struct Imports(HashMap<String, String>);

impl FileResolver for Imports {
    fn open_file(&self, name: &str) -> std::result::Result<File, protox::Error> {
        match self.0.get(name) {
            Some(source) => File::from_source(name, source),
            None => Err(protox::Error::file_not_found(name)),
        }
    }
}

fn compile(sources: HashMap<String, String>) -> Result<FileDescriptor> {
    let failed = |e: protox::Error| {
        SchemaRegError::config(format!(
            "registered Protobuf schema does not compile: {e}. An import needs a registry \
             reference of the same name, or an entry in \
             DynamicProtobufDecoderBuilder::dependencies"
        ))
    };
    let mut resolver = ChainFileResolver::new();
    resolver.add(Imports(sources));
    resolver.add(GoogleFileResolver::new());
    let mut compiler = protox::Compiler::with_file_resolver(resolver);
    compiler.include_imports(true);
    compiler.open_file(ROOT).map_err(failed)?;
    compiler
        .descriptor_pool()
        .get_file_by_name(ROOT)
        .ok_or_else(|| SchemaRegError::invalid_state("compiled schema has no root file"))
}

/// Builder for [`DynamicProtobufDecoder`]; only [`registry`](Self::registry)
/// is required.
#[must_use = "a builder does nothing until `build` is called"]
pub struct DynamicProtobufDecoderBuilder<C> {
    registry: Option<C>,
    rules: crate::RulePolicy,
    dependencies: HashMap<String, String>,
    cache_capacity: usize,
}

impl<C: SchemaRegistryClient> DynamicProtobufDecoderBuilder<C> {
    /// Set the registry client (required).
    pub fn registry(mut self, registry: C) -> Self {
        self.registry = Some(registry);
        self
    }

    /// What to do with a schema whose data-contract rules apply on read
    /// (default: [`RulePolicy::Enforce`](crate::RulePolicy::Enforce)).
    pub fn rule_policy(mut self, policy: crate::RulePolicy) -> Self {
        self.rules = policy;
        self
    }

    /// `(import name, .proto source)` pairs for imports the registry holds no
    /// reference for, such as `confluent/meta.proto`, which Confluent's own
    /// serializers carry built in. A registry reference of the same name wins.
    pub fn dependencies<N, S>(mut self, dependencies: impl IntoIterator<Item = (N, S)>) -> Self
    where
        N: Into<String>,
        S: Into<String>,
    {
        self.dependencies.extend(
            dependencies
                .into_iter()
                .map(|(name, source)| (name.into(), source.into())),
        );
        self
    }

    /// Bound the compiled-schema cache (default:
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
    pub fn build(self) -> Result<DynamicProtobufDecoder<C>> {
        let registry = self.registry.ok_or_else(|| {
            SchemaRegError::config("DynamicProtobufDecoder: registry must be set")
        })?;
        Ok(DynamicProtobufDecoder::with(
            registry,
            self.rules,
            self.dependencies,
            self.cache_capacity,
        ))
    }
}

impl<C> std::fmt::Debug for DynamicProtobufDecoderBuilder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicProtobufDecoderBuilder")
            .field("registry", &self.registry.is_some())
            .field("rules", &self.rules)
            .field("dependencies", &self.dependencies.len())
            .field("cache_capacity", &self.cache_capacity)
            .finish()
    }
}
