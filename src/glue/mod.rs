//! AWS Glue Schema Registry wire format and client types.
//!
//! This module is always available — no extra dependencies required.
//! It provides the Glue wire format encoder/decoder, types, a pluggable
//! client trait, and a caching wrapper.
//!
//! When the `glue` feature is enabled, [`AwsGlueSchemaRegistry`] provides
//! a ready-made AWS SDK client.
//!
//! # Wire Format
//!
//! The AWS Glue wire format uses an 18-byte header:
//!
//! ```text
//! ┌──────────┬─────────────┬──────────────────────┬──────────────────┐
//! │ 0x03 (1B)│ Compr. (1B) │ Schema Version UUID  │ Payload (N bytes)│
//! │          │             │      (16B, BE)        │                  │
//! └──────────┴─────────────┴──────────────────────┴──────────────────┘
//! ```
//!
//! - **Byte 0**: Header version byte (`0x03`)
//! - **Byte 1**: Compression indicator (`0x00` = none, `0x05` = ZLIB)
//! - **Bytes 2–17**: Schema version ID as a 128-bit UUID (big-endian)
//! - **Bytes 18+**: Payload (ZLIB-compressed if byte 1 is `0x05`)

#[cfg(feature = "glue")]
mod client;
#[cfg(feature = "glue")]
mod error;

#[cfg(feature = "glue")]
pub use client::{AwsGlueSchemaRegistry, AwsGlueSchemaRegistryBuilder};

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
#[cfg(feature = "glue")]
use flate2::Compression;
#[cfg(feature = "glue")]
use flate2::read::ZlibDecoder;
#[cfg(feature = "glue")]
use flate2::write::ZlibEncoder;
#[cfg(feature = "glue")]
use std::io::{Read, Write};

use crate::cache::DEFAULT_CACHE_CAPACITY;
use crate::cache_inner::InMemoryCache;
use crate::error::{Result, SchemaRegError};
use crate::traits::AnySchemaCache;

// ── Constants ────────────────────────────────────────────────────────────

/// Header version byte for the AWS Glue wire format.
pub(crate) const GLUE_HEADER_VERSION_BYTE: u8 = 0x03;

/// Compression indicator: no compression.
pub(crate) const GLUE_COMPRESSION_NONE_BYTE: u8 = 0x00;

/// Compression indicator: ZLIB compression.
pub(crate) const GLUE_COMPRESSION_ZLIB_BYTE: u8 = 0x05;

/// Size of the Glue wire format header (version + compression + 16-byte UUID).
pub(crate) const GLUE_HEADER_SIZE: usize = 18;

/// Size of the UUID field in the Glue wire format.
const UUID_SIZE: usize = 16;

// ── Types ────────────────────────────────────────────────────────────────

/// Error returned when [`CachedGlueSchemaRegistry::warm_cache`] fails to
/// load one or more version IDs.
///
/// Successfully fetched IDs **are** cached. Callers can inspect
/// [`failures`](WarmGlueCacheError::failures) to decide whether to retry.
#[derive(Debug, Clone)]
pub struct WarmGlueCacheError {
    /// The version IDs that could not be fetched, along with the per-ID error.
    pub failures: Vec<(GlueSchemaVersionId, SchemaRegError)>,
}

impl fmt::Display for WarmGlueCacheError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "warm_cache failed for {} Glue schema version ID(s):",
            self.failures.len()
        )?;
        for (id, e) in &self.failures {
            write!(f, " id {id}: {e};")?;
        }
        Ok(())
    }
}

impl std::error::Error for WarmGlueCacheError {}

/// Schema version identifier used by the AWS Glue Schema Registry.
///
/// Wraps a [`uuid::Uuid`], whose byte order is already the big-endian
/// ("network order") layout the Glue wire header uses, so
/// [`as_bytes`](Self::as_bytes) is exactly what goes on the topic. Converts
/// freely to and from `Uuid`, which is what the AWS SDK hands back as a string.
///
/// The newtype keeps a Glue version ID from being confused with a
/// [`SchemaGuid`](crate::SchemaGuid) — also a UUID, but a Confluent concept.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GlueSchemaVersionId(uuid::Uuid);

impl GlueSchemaVersionId {
    /// Wrap the 16 big-endian bytes exactly as they appear in the wire header.
    #[inline]
    #[must_use]
    pub const fn from_bytes(bytes: [u8; UUID_SIZE]) -> Self {
        Self(uuid::Uuid::from_bytes(bytes))
    }

    /// Return the 16 big-endian bytes as they appear in the wire header.
    #[inline]
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; UUID_SIZE] {
        self.0.as_bytes()
    }

    /// Borrow the underlying [`uuid::Uuid`].
    #[inline]
    #[must_use]
    pub const fn as_uuid(&self) -> &uuid::Uuid {
        &self.0
    }
}

impl From<uuid::Uuid> for GlueSchemaVersionId {
    #[inline]
    fn from(uuid: uuid::Uuid) -> Self {
        Self(uuid)
    }
}

impl From<GlueSchemaVersionId> for uuid::Uuid {
    #[inline]
    fn from(id: GlueSchemaVersionId) -> Self {
        id.0
    }
}

impl From<[u8; UUID_SIZE]> for GlueSchemaVersionId {
    #[inline]
    fn from(bytes: [u8; UUID_SIZE]) -> Self {
        Self::from_bytes(bytes)
    }
}

impl From<GlueSchemaVersionId> for [u8; UUID_SIZE] {
    #[inline]
    fn from(id: GlueSchemaVersionId) -> Self {
        id.0.into_bytes()
    }
}

impl fmt::Display for GlueSchemaVersionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // `Uuid`'s Display is the canonical hyphenated lowercase form, which is
        // the shape Glue's `SchemaVersionId` field uses.
        self.0.fmt(f)
    }
}

impl fmt::Debug for GlueSchemaVersionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GlueSchemaVersionId({})", self.0)
    }
}

impl FromStr for GlueSchemaVersionId {
    type Err = SchemaRegError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        uuid::Uuid::parse_str(s).map(Self).map_err(|e| {
            SchemaRegError::config(format!("invalid Glue schema version ID '{s}': {e}"))
        })
    }
}

fn glue_schema_lookup_cancelled_error(id: &GlueSchemaVersionId) -> SchemaRegError {
    SchemaRegError::invalid_state(format!(
        "glue schema lookup cancelled before completion for id {id}"
    ))
}

/// Compression type used in the AWS Glue wire format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum GlueCompression {
    /// No compression (wire format byte `0x00`).
    #[default]
    None,
    /// ZLIB compression (wire format byte `0x05`).
    Zlib,
}

impl GlueCompression {
    /// Return the canonical uppercase name (`"NONE"`, `"ZLIB"`).
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::Zlib => "ZLIB",
        }
    }
}

impl fmt::Display for GlueCompression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Data format supported by the AWS Glue Schema Registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum GlueDataFormat {
    /// Apache Avro.
    Avro,
    /// JSON Schema.
    Json,
    /// Protocol Buffers.
    Protobuf,
}

impl GlueDataFormat {
    /// Return the canonical uppercase name (`"AVRO"`, `"JSON"`, `"PROTOBUF"`).
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Avro => "AVRO",
            Self::Json => "JSON",
            Self::Protobuf => "PROTOBUF",
        }
    }
}

impl fmt::Display for GlueDataFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for GlueDataFormat {
    type Err = SchemaRegError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("AVRO") {
            Ok(Self::Avro)
        } else if s.eq_ignore_ascii_case("JSON") {
            Ok(Self::Json)
        } else if s.eq_ignore_ascii_case("PROTOBUF") {
            Ok(Self::Protobuf)
        } else {
            Err(SchemaRegError::invalid_state(format!(
                "unknown Glue data format: '{s}'"
            )))
        }
    }
}

/// A schema retrieved from the AWS Glue Schema Registry.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GlueSchema {
    /// Globally unique schema version ID (UUID).
    pub schema_version_id: GlueSchemaVersionId,
    /// Data format (Avro, JSON, Protobuf).
    pub data_format: GlueDataFormat,
    /// Schema definition string.
    ///
    /// Stored as a reference-counted string so that cloning an `Arc<GlueSchema>`
    /// from a cache hit does not duplicate the schema bytes.
    pub schema_definition: Arc<str>,
    /// Schema ARN (present when fetched from the registry).
    pub schema_arn: Option<String>,
    /// Schema version number within its schema (1-based, present when fetched).
    pub version_number: Option<i64>,
}

impl GlueSchema {
    /// Create a schema with the given version ID, data format, and definition.
    ///
    /// Accepts any type that converts to `Arc<str>`: `&str`, `String`,
    /// or an already-allocated `Arc<str>`.
    pub fn new(
        schema_version_id: GlueSchemaVersionId,
        data_format: GlueDataFormat,
        schema_definition: impl Into<Arc<str>>,
    ) -> Self {
        Self {
            schema_version_id,
            data_format,
            schema_definition: schema_definition.into(),
            schema_arn: None,
            version_number: None,
        }
    }

    /// Set the schema ARN and version number.
    pub fn with_metadata(mut self, schema_arn: impl Into<String>, version_number: i64) -> Self {
        self.schema_arn = Some(schema_arn.into());
        self.version_number = Some(version_number);
        self
    }
}

// ── Wire format ──────────────────────────────────────────────────────────

/// Encode a payload with the AWS Glue wire format header.
pub fn encode_glue_wire_format(
    schema_version_id: GlueSchemaVersionId,
    payload: &[u8],
    compression: GlueCompression,
) -> Result<Bytes> {
    let compressed;
    let (compression_byte, payload_bytes): (u8, &[u8]) = match compression {
        GlueCompression::None => (GLUE_COMPRESSION_NONE_BYTE, payload),
        GlueCompression::Zlib => {
            compressed = compress_zlib(payload)?;
            (GLUE_COMPRESSION_ZLIB_BYTE, &compressed)
        }
    };
    Ok(frame_glue_payload(
        schema_version_id,
        compression_byte,
        payload_bytes,
    ))
}

fn frame_glue_payload(
    schema_version_id: GlueSchemaVersionId,
    compression_byte: u8,
    payload_bytes: &[u8],
) -> Bytes {
    let mut buf = BytesMut::with_capacity(GLUE_HEADER_SIZE + payload_bytes.len());
    buf.put_u8(GLUE_HEADER_VERSION_BYTE);
    buf.put_u8(compression_byte);
    buf.put_slice(schema_version_id.as_bytes());
    buf.put_slice(payload_bytes);
    buf.freeze()
}

/// Decode an AWS Glue wire format message.
pub fn decode_glue_wire_format(data: &[u8]) -> Result<(GlueSchemaVersionId, Vec<u8>)> {
    let (schema_version_id, compression) = validate_glue_wire_header(data)?;
    let raw = &data[GLUE_HEADER_SIZE..];
    let payload = match compression {
        GlueCompression::None => raw.to_vec(),
        GlueCompression::Zlib => decompress_zlib(raw)?,
    };
    Ok((schema_version_id, payload))
}

/// Decode an AWS Glue wire format message, borrowing the payload when possible.
pub fn decode_glue_wire_format_borrowed(
    data: &[u8],
) -> Result<(GlueSchemaVersionId, Cow<'_, [u8]>)> {
    let (schema_version_id, compression) = validate_glue_wire_header(data)?;
    let raw = &data[GLUE_HEADER_SIZE..];
    let payload = match compression {
        GlueCompression::None => Cow::Borrowed(raw),
        GlueCompression::Zlib => Cow::Owned(decompress_zlib(raw)?),
    };
    Ok((schema_version_id, payload))
}

/// Decode an AWS Glue wire format message, returning a [`Bytes`] payload.
pub fn decode_glue_wire_format_bytes(data: &Bytes) -> Result<(GlueSchemaVersionId, Bytes)> {
    let (schema_version_id, compression) = validate_glue_wire_header(data)?;
    let payload = match compression {
        GlueCompression::None => data.slice(GLUE_HEADER_SIZE..),
        GlueCompression::Zlib => {
            let decompressed = decompress_zlib(&data[GLUE_HEADER_SIZE..])?;
            Bytes::from(decompressed)
        }
    };
    Ok((schema_version_id, payload))
}

pub(crate) fn validate_glue_wire_header(
    data: &[u8],
) -> Result<(GlueSchemaVersionId, GlueCompression)> {
    if data.len() < GLUE_HEADER_SIZE {
        return Err(SchemaRegError::wire_format(format!(
            "Glue wire format data too short: expected at least {GLUE_HEADER_SIZE} bytes, got {}",
            data.len()
        )));
    }
    if data[0] != GLUE_HEADER_VERSION_BYTE {
        return Err(SchemaRegError::wire_format(format!(
            "invalid Glue wire format header version byte: expected 0x{GLUE_HEADER_VERSION_BYTE:02X}, got 0x{:02X}",
            data[0]
        )));
    }
    let compression = match data[1] {
        GLUE_COMPRESSION_NONE_BYTE => GlueCompression::None,
        GLUE_COMPRESSION_ZLIB_BYTE => GlueCompression::Zlib,
        other => {
            return Err(SchemaRegError::wire_format(format!(
                "unknown Glue wire format compression byte: 0x{other:02X}"
            )));
        }
    };
    let mut uuid_bytes = [0u8; UUID_SIZE];
    uuid_bytes.copy_from_slice(&data[2..GLUE_HEADER_SIZE]);
    Ok((GlueSchemaVersionId::from_bytes(uuid_bytes), compression))
}

#[cfg(feature = "glue")]
fn compress_zlib(data: &[u8]) -> Result<Vec<u8>> {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(data)
        .map_err(|e| SchemaRegError::wire_format(format!("ZLIB compression failed: {e}")))?;
    encoder
        .finish()
        .map_err(|e| SchemaRegError::wire_format(format!("ZLIB compression failed: {e}")))
}

#[cfg(not(feature = "glue"))]
fn compress_zlib(_data: &[u8]) -> Result<Vec<u8>> {
    Err(SchemaRegError::wire_format(
        "Glue ZLIB compression requires the `glue` Cargo feature",
    ))
}

/// Maximum decompressed size (128 MiB) to protect against decompression bombs.
#[cfg(feature = "glue")]
const MAX_DECOMPRESSED_SIZE: usize = 128 * 1024 * 1024;

#[cfg(feature = "glue")]
pub(crate) fn decompress_zlib(data: &[u8]) -> Result<Vec<u8>> {
    decompress_limited(data, MAX_DECOMPRESSED_SIZE)
}

#[cfg(feature = "glue")]
fn decompress_limited(data: &[u8], limit: usize) -> Result<Vec<u8>> {
    let decoder = ZlibDecoder::new(data);
    let mut limited = decoder.take(limit as u64 + 1);
    let mut decompressed = Vec::new();
    limited
        .read_to_end(&mut decompressed)
        .map_err(|e| SchemaRegError::wire_format(format!("ZLIB decompression failed: {e}")))?;
    if decompressed.len() > limit {
        return Err(SchemaRegError::wire_format(format!(
            "ZLIB decompressed size {} exceeds maximum {} bytes (possible decompression bomb)",
            decompressed.len(),
            limit
        )));
    }
    Ok(decompressed)
}

#[cfg(not(feature = "glue"))]
pub(crate) fn decompress_zlib(_data: &[u8]) -> Result<Vec<u8>> {
    Err(SchemaRegError::wire_format(
        "Glue ZLIB decompression requires the `glue` Cargo feature",
    ))
}

// ── Trait ─────────────────────────────────────────────────────────────────

/// Async client interface for the AWS Glue Schema Registry.
pub trait GlueSchemaRegistryClient: Send + Sync {
    /// Retrieve a schema by its version ID (the UUID from the wire format).
    ///
    /// The returned `Arc<GlueSchema>` allows callers to hold a zero-copy
    /// reference into the cache without cloning the schema bytes.
    fn get_schema_by_version_id(
        &self,
        id: GlueSchemaVersionId,
    ) -> impl Future<Output = Result<Arc<GlueSchema>>> + Send + '_;

    /// Look up a matching definition without writing. Returns `None` only on a confirmed miss.
    ///
    /// AWS Glue uses `GetSchemaByDefinition` and polls `GetSchemaVersion` for pending
    /// versions. A format mismatch, an unusable version or a failed read returns
    /// an error. Clients without lookup support return [`SchemaRegError::NotSupported`].
    fn lookup_schema<'a>(
        &'a self,
        _schema_name: &'a str,
        _schema: &'a str,
        _data_format: GlueDataFormat,
    ) -> impl Future<Output = Result<Option<GlueSchemaVersionId>>> + Send + 'a {
        async {
            Err(SchemaRegError::not_supported(
                "lookup_schema is not supported by this Glue registry implementation",
            ))
        }
    }

    /// Register a version. Use `lookup_schema` for read-only access.
    fn register_schema<'a>(
        &'a self,
        schema_name: &'a str,
        schema: &'a str,
        data_format: GlueDataFormat,
    ) -> impl Future<Output = Result<GlueSchemaVersionId>> + Send + 'a;

    /// Probe the registry for connectivity and credentials.
    ///
    /// Returns `Ok(())` when the registry is reachable. Designed for Kubernetes
    /// readiness probes and startup preflight checks.
    /// Default: `Err(NotSupported)`.
    fn health_check(&self) -> impl Future<Output = Result<()>> + Send + '_ {
        async {
            Err(SchemaRegError::not_supported(
                "health_check is not supported by this Glue registry implementation",
            ))
        }
    }
}

impl<T: GlueSchemaRegistryClient + ?Sized> GlueSchemaRegistryClient for &T {
    fn get_schema_by_version_id(
        &self,
        id: GlueSchemaVersionId,
    ) -> impl Future<Output = Result<Arc<GlueSchema>>> + Send + '_ {
        T::get_schema_by_version_id(self, id)
    }
    fn lookup_schema<'a>(
        &'a self,
        schema_name: &'a str,
        schema: &'a str,
        data_format: GlueDataFormat,
    ) -> impl Future<Output = Result<Option<GlueSchemaVersionId>>> + Send + 'a {
        T::lookup_schema(self, schema_name, schema, data_format)
    }

    fn register_schema<'a>(
        &'a self,
        schema_name: &'a str,
        schema: &'a str,
        data_format: GlueDataFormat,
    ) -> impl Future<Output = Result<GlueSchemaVersionId>> + Send + 'a {
        T::register_schema(self, schema_name, schema, data_format)
    }
    fn health_check(&self) -> impl Future<Output = Result<()>> + Send + '_ {
        T::health_check(self)
    }
}

impl<T: GlueSchemaRegistryClient + ?Sized> GlueSchemaRegistryClient for std::sync::Arc<T> {
    fn get_schema_by_version_id(
        &self,
        id: GlueSchemaVersionId,
    ) -> impl Future<Output = Result<Arc<GlueSchema>>> + Send + '_ {
        T::get_schema_by_version_id(self, id)
    }
    fn lookup_schema<'a>(
        &'a self,
        schema_name: &'a str,
        schema: &'a str,
        data_format: GlueDataFormat,
    ) -> impl Future<Output = Result<Option<GlueSchemaVersionId>>> + Send + 'a {
        T::lookup_schema(self, schema_name, schema, data_format)
    }

    fn register_schema<'a>(
        &'a self,
        schema_name: &'a str,
        schema: &'a str,
        data_format: GlueDataFormat,
    ) -> impl Future<Output = Result<GlueSchemaVersionId>> + Send + 'a {
        T::register_schema(self, schema_name, schema, data_format)
    }
    fn health_check(&self) -> impl Future<Output = Result<()>> + Send + '_ {
        T::health_check(self)
    }
}

// ── DynGlueSchemaRegistryClient ──────────────────────────────────────────

/// Object-safe variant of [`GlueSchemaRegistryClient`].
///
/// Because [`GlueSchemaRegistryClient`] uses `impl Future` return types (RPITIT)
/// it cannot be used as `dyn GlueSchemaRegistryClient`. This trait provides the
/// same interface with [`Pin<Box<dyn Future>>`] return types, enabling you to
/// hold and pass Glue registry clients as trait objects:
///
/// ```rust,ignore
/// use std::sync::Arc;
/// use schemreg::DynGlueSchemaRegistryClient;
///
/// fn use_registry(client: Arc<dyn DynGlueSchemaRegistryClient>) {
///     // store in structs, pass across async boundaries, etc.
/// }
/// ```
///
/// A blanket implementation is provided for every type that implements
/// [`GlueSchemaRegistryClient`], so no extra `impl` is needed.
pub trait DynGlueSchemaRegistryClient: Send + Sync {
    /// Retrieve a schema by its version ID (the UUID from the wire format).
    fn get_schema_by_version_id<'a>(
        &'a self,
        id: GlueSchemaVersionId,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Arc<GlueSchema>>> + Send + 'a>>;

    /// Look up a matching definition without writing. Returns `None` only on a confirmed miss.
    fn lookup_schema<'a>(
        &'a self,
        schema_name: &'a str,
        schema: &'a str,
        data_format: GlueDataFormat,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Option<GlueSchemaVersionId>>> + Send + 'a>>;

    /// Register a version. Use `lookup_schema` for read-only access.
    fn register_schema<'a>(
        &'a self,
        schema_name: &'a str,
        schema: &'a str,
        data_format: GlueDataFormat,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<GlueSchemaVersionId>> + Send + 'a>>;

    /// Probe the registry for connectivity and credentials.
    fn health_check<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
}

/// Blanket implementation: any [`GlueSchemaRegistryClient`] is automatically a
/// [`DynGlueSchemaRegistryClient`].
impl<T: GlueSchemaRegistryClient> DynGlueSchemaRegistryClient for T {
    fn get_schema_by_version_id<'a>(
        &'a self,
        id: GlueSchemaVersionId,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Arc<GlueSchema>>> + Send + 'a>> {
        Box::pin(GlueSchemaRegistryClient::get_schema_by_version_id(self, id))
    }
    fn lookup_schema<'a>(
        &'a self,
        schema_name: &'a str,
        schema: &'a str,
        data_format: GlueDataFormat,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Option<GlueSchemaVersionId>>> + Send + 'a>>
    {
        Box::pin(GlueSchemaRegistryClient::lookup_schema(
            self,
            schema_name,
            schema,
            data_format,
        ))
    }

    fn register_schema<'a>(
        &'a self,
        schema_name: &'a str,
        schema: &'a str,
        data_format: GlueDataFormat,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<GlueSchemaVersionId>> + Send + 'a>> {
        Box::pin(GlueSchemaRegistryClient::register_schema(
            self,
            schema_name,
            schema,
            data_format,
        ))
    }
    fn health_check<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(GlueSchemaRegistryClient::health_check(self))
    }
}

// ── CachedGlueSchemaRegistry ─────────────────────────────────────────────

/// Caching wrapper around any [`GlueSchemaRegistryClient`].
pub struct CachedGlueSchemaRegistry<C> {
    inner: C,
    cache: InMemoryCache<GlueSchemaVersionId, GlueSchema>,
}

impl<C: GlueSchemaRegistryClient> CachedGlueSchemaRegistry<C> {
    /// Wrap the given client with a bounded in-memory cache.
    ///
    /// Defaults to [`DEFAULT_CACHE_CAPACITY`] (1 000) entries,
    /// evicting the oldest entry on each insert once the limit is reached.
    /// Use [`with_capacity`](Self::with_capacity) to override.
    pub fn new(inner: C) -> Self {
        Self::with_capacity(inner, DEFAULT_CACHE_CAPACITY)
    }

    /// Wrap the given client with a bounded in-memory cache.
    pub fn with_capacity(inner: C, max_entries: usize) -> Self {
        let max_entries = max_entries.max(1);
        Self {
            inner,
            cache: InMemoryCache::new(Some(max_entries), glue_schema_lookup_cancelled_error)
                .named("glue.schema"),
        }
    }

    /// Returns a reference to the inner (uncached) client.
    pub fn inner(&self) -> &C {
        &self.inner
    }

    /// Number of schemas currently in the cache.
    pub fn cache_len(&self) -> usize {
        self.cache.len()
    }

    /// Hit, miss, eviction and fill counters of the schema-version cache; see
    /// [`CacheStats`](crate::CacheStats).
    #[must_use]
    pub fn stats(&self) -> crate::CacheStats {
        self.cache.stats()
    }

    /// Returns `true` if the cache contains no schemas.
    pub fn cache_is_empty(&self) -> bool {
        self.cache.is_empty()
    }

    /// Clear the schema cache.
    pub fn clear_cache(&self) {
        self.cache.clear();
    }

    /// Remove a single schema version ID from the cache.
    pub fn invalidate(&self, version_id: GlueSchemaVersionId) {
        self.cache.invalidate(&version_id);
    }

    /// Remove all cached schemas.
    pub fn invalidate_all(&self) {
        self.cache.clear();
    }

    /// Pre-fetch a set of schema version IDs into the cache.
    ///
    /// Duplicate IDs are deduplicated automatically. At most
    /// [`WARM_CACHE_CONCURRENCY`](crate::cache::WARM_CACHE_CONCURRENCY) fetches
    /// are in flight at once, with no per-batch barrier. Failures are collected
    /// instead of failing fast; see [`WarmGlueCacheError`].
    ///
    /// Accepts anything iterable over [`GlueSchemaVersionId`] — a slice, a
    /// `Vec`, or an iterator — mirroring
    /// [`CachedSchemaRegistry::warm_cache`](crate::CachedSchemaRegistry::warm_cache).
    ///
    /// # Errors
    ///
    /// Returns a [`WarmGlueCacheError`] if one or more IDs could not be fetched.
    /// IDs that loaded successfully remain in the cache.
    pub async fn warm_cache(
        &self,
        version_ids: impl IntoIterator<Item = impl Into<GlueSchemaVersionId>>,
    ) -> std::result::Result<(), WarmGlueCacheError> {
        use futures::StreamExt as _;

        let unique: HashSet<GlueSchemaVersionId> =
            version_ids.into_iter().map(Into::into).collect();
        if unique.is_empty() {
            return Ok(());
        }

        let failures: Vec<(GlueSchemaVersionId, SchemaRegError)> = futures::stream::iter(unique)
            .map(|id| async move {
                let result = self
                    .cache
                    .get_or_fetch(id, || self.inner.get_schema_by_version_id(id))
                    .await;
                result.err().map(|e| (id, e))
            })
            .buffer_unordered(crate::cache::WARM_CACHE_CONCURRENCY)
            .filter_map(std::future::ready)
            .collect()
            .await;

        if failures.is_empty() {
            Ok(())
        } else {
            Err(WarmGlueCacheError { failures })
        }
    }

    /// Retrieve a schema by its version ID.
    pub async fn get_schema_by_version_id(
        &self,
        id: GlueSchemaVersionId,
    ) -> Result<Arc<GlueSchema>> {
        self.cache
            .get_or_fetch(id, || self.inner.get_schema_by_version_id(id))
            .await
    }

    /// Forward a read-only definition lookup without caching mutable name mappings.
    pub async fn lookup_schema(
        &self,
        schema_name: &str,
        schema: &str,
        data_format: GlueDataFormat,
    ) -> Result<Option<GlueSchemaVersionId>> {
        self.inner
            .lookup_schema(schema_name, schema, data_format)
            .await
    }

    /// Register a schema version under the given schema name.
    pub async fn register_schema(
        &self,
        schema_name: &str,
        schema: &str,
        data_format: GlueDataFormat,
    ) -> Result<GlueSchemaVersionId> {
        self.inner
            .register_schema(schema_name, schema, data_format)
            .await
    }
}

impl<C> fmt::Debug for CachedGlueSchemaRegistry<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedGlueSchemaRegistry")
            .field("cache_len", &self.cache.len())
            .field("cache", &self.cache)
            .finish()
    }
}

impl<C: GlueSchemaRegistryClient> GlueSchemaRegistryClient for CachedGlueSchemaRegistry<C> {
    async fn get_schema_by_version_id(&self, id: GlueSchemaVersionId) -> Result<Arc<GlueSchema>> {
        self.get_schema_by_version_id(id).await
    }

    async fn lookup_schema(
        &self,
        schema_name: &str,
        schema: &str,
        data_format: GlueDataFormat,
    ) -> Result<Option<GlueSchemaVersionId>> {
        self.lookup_schema(schema_name, schema, data_format).await
    }

    async fn register_schema(
        &self,
        schema_name: &str,
        schema: &str,
        data_format: GlueDataFormat,
    ) -> Result<GlueSchemaVersionId> {
        self.register_schema(schema_name, schema, data_format).await
    }

    fn health_check(&self) -> impl Future<Output = Result<()>> + Send + '_ {
        self.inner.health_check()
    }
}

impl<C: GlueSchemaRegistryClient> AnySchemaCache for CachedGlueSchemaRegistry<C> {
    type Id = GlueSchemaVersionId;

    fn cache_len(&self) -> usize {
        Self::cache_len(self)
    }

    fn cache_is_empty(&self) -> bool {
        Self::cache_is_empty(self)
    }

    fn clear_cache(&self) {
        Self::clear_cache(self)
    }

    fn invalidate(&self, id: Self::Id) {
        Self::invalidate(self, id)
    }

    fn invalidate_all(&self) {
        Self::invalidate_all(self)
    }

    fn warm_cache<'a>(
        &'a self,
        ids: &'a [Self::Id],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            Self::warm_cache(self, ids.iter().copied())
                .await
                .map_err(|e| SchemaRegError::representative(e.failures))
        })
    }
}

#[test]
#[allow(clippy::unwrap_used, clippy::panic)]
fn aws_stored_bodies_reassemble_byte_for_byte() {
    for row in include_str!("../../tests/fixtures/glue.tsv").lines() {
        let fields: Vec<_> = row.split('\t').collect();
        let id = fields[1].parse().unwrap();
        let compression = match fields[0] {
            "NONE" => GLUE_COMPRESSION_NONE_BYTE,
            "ZLIB" => GLUE_COMPRESSION_ZLIB_BYTE,
            _ => panic!("unexpected fixture mode"),
        };
        let frame: Vec<_> = fields[3]
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect();
        assert!(frame_glue_payload(id, compression, &frame[GLUE_HEADER_SIZE..]) == frame);
    }
}

#[cfg(all(test, feature = "glue"))]
#[test]
fn glue_expansion_stops_at_boundary() -> Result<()> {
    assert_eq!(MAX_DECOMPRESSED_SIZE, 128 * 1024 * 1024);
    let compressed = compress_zlib(&[7; 1024])?;
    assert_eq!(decompress_limited(&compressed, 1024)?.len(), 1024);
    assert!(matches!(decompress_limited(&compressed, 1023), Err(e) if e.is_wire_format_error()));
    Ok(())
}
