//! Native Apicurio Registry v3 HTTP client.
//!
//! Implements [`SchemaRegistryClient`] against the Apicurio Registry REST API v3
//! (`/apis/registry/v3/`).  The client is compatible with Apicurio Registry 3.x
//! and supports Avro, JSON Schema, and Protobuf artifact types.
//!
//! # Subject ↔ Artifact ID mapping
//!
//! Apicurio v3 uses a two-dimensional **group + artifact ID** address space.
//! The [`SchemaRegistryClient`] trait uses a single `subject` string.  The
//! mapping is:
//!
//! | Subject string | Group ID | Artifact ID |
//! |---|---|---|
//! | `"orders-value"` | `"default"` | `"orders-value"` |
//! | `"mygroup/orders-value"` | `"mygroup"` | `"orders-value"` |
//!
//! Use [`ArtifactId::to_subject`] to encode and [`ArtifactId::from_subject`] to
//! decode.  Callers who only use the default group can pass plain subject names
//! and the client will use the configured `default_group` (default: `"default"`).

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::{Result, SchemaRegError, error_code};
use crate::http::{
    HttpClient, HttpClientConfig, TlsSettings, check_endpoints, percent_encode, split_urls,
    validate_subject,
};
use crate::retry::RetryPolicy;
use crate::traits::SchemaRegistryClient;
use crate::types::{
    ArtifactId, CompatibilityLevel, Schema, SchemaId, SchemaReference, SchemaType, SchemaVersion,
};

const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_GROUP: &str = "default";
const API_PREFIX: &str = "/apis/registry/v3";

/// Apicurio's version expression for "whatever is current".
const LATEST_VERSION_EXPRESSION: &str = "branch=latest";

/// Page size used when walking Apicurio's paginated search / version endpoints.
///
/// Apicurio caps `limit` server-side; 500 is comfortably within every 3.x
/// default and keeps the number of round-trips low for large registries.
const PAGE_SIZE: usize = 500;

/// The one response header Apicurio v3 still sets on a content endpoint, and
/// only on `/ids/globalIds/{id}` with `returnArtifactType=true`.
///
/// Registry v2 also returned `X-Registry-GlobalId`, `-Version`, `-GroupId`, and
/// `-ArtifactId`; v3 dropped them. Reading a schema's identity out of headers
/// is therefore no longer possible, which is why the subject-addressed lookups
/// below fetch version metadata explicitly instead of inventing an ID.
const HDR_ARTIFACT_TYPE: &str = "x-registry-artifacttype";

/// Versions compared by a lookup that carries references.
const MAX_REFERENCE_LOOKUP: usize = 20;

/// Apicurio's name for the compatibility rule, in both the artifact-scoped and
/// the global (`/admin`) rule namespaces.
const COMPATIBILITY_RULE: &str = "COMPATIBILITY";

// ── JSON request / response types ─────────────────────────────────────────────

/// Which Apicurio identifier the numeric schema ID on the wire names.
///
/// Apicurio numbers every stored content (`contentId`) and every artifact
/// version (`globalId`); identical content registered twice shares one
/// `contentId`. The two sequences diverge as soon as content repeats, so a
/// producer and a consumer must agree on the kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum ApicurioIdKind {
    /// `contentId` — **default**, and the default of Apicurio 3's own serdes
    /// and of its Confluent-compatible API.
    #[default]
    ContentId,
    /// `globalId` — the default of Apicurio 2's serdes
    /// (`apicurio.registry.use-id=globalId`).
    GlobalId,
}

/// An Apicurio problem-details error body.
#[derive(Deserialize)]
struct ApicurioError {
    detail: Option<String>,
    title: Option<String>,
    message: Option<String>,
    /// The server-side exception, e.g. `RuleViolationException`.
    name: Option<String>,
}

impl ApicurioError {
    fn into_message(self) -> String {
        self.detail
            .or(self.message)
            .or(self.title)
            .unwrap_or_else(|| "unknown error".to_string())
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateArtifactRequest<'a> {
    artifact_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    artifact_type: Option<&'a str>,
    first_version: CreateVersionWrapper<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateVersionWrapper<'a> {
    content: VersionContentRequest<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VersionContentRequest<'a> {
    content: &'a str,
    content_type: &'a str,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    references: Vec<ArtifactReferenceJson>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ArtifactReferenceJson {
    group_id: Option<String>,
    artifact_id: String,
    version: String,
    name: String,
}

/// One item of `GET /ids/{kind}/{id}/references`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredReference {
    group_id: Option<String>,
    artifact_id: String,
    version: Option<serde_json::Value>,
    name: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateArtifactResponse {
    version: CreateArtifactVersionInfo,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateArtifactVersionInfo {
    global_id: i64,
    content_id: i64,
}

/// `GET /groups/{g}/artifacts/{a}/versions/{expr}` — the version's identity.
///
/// The sibling `/content` route returns the schema text but nothing that
/// identifies it, so both are needed to build a complete [`Schema`].
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct VersionMetaData {
    global_id: i64,
    content_id: i64,
    version: Option<serde_json::Value>,
    artifact_type: Option<String>,
    group_id: Option<String>,
    artifact_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArtifactVersionList {
    versions: Vec<ArtifactVersionSummary>,
    /// Total number of versions matching the query, across all pages.
    #[serde(default)]
    count: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArtifactVersionSummary {
    version: Option<serde_json::Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArtifactSearchResults {
    artifacts: Vec<SearchedArtifact>,
    /// Total number of artifacts matching the query, across all pages.
    #[serde(default)]
    count: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SearchedArtifact {
    artifact_id: String,
    group_id: Option<String>,
}

#[derive(Deserialize)]
struct CompatibilityTestResult {
    compatible: bool,
}

/// `PUT /…/rules/{ruleType}` (`Rule`) and `POST /…/rules` (`CreateRule`) share
/// one shape, which is why one struct serves both.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RuleRequest {
    rule_type: &'static str,
    config: &'static str,
}

#[derive(Deserialize)]
struct GetCompatibilityRuleResponse {
    config: String,
}

/// `POST /search/versions` — the read-only content lookup behind
/// [`SchemaRegistryClient::lookup_schema`].
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct VersionSearchResults {
    versions: Vec<SearchedVersion>,
    #[serde(default)]
    count: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SearchedVersion {
    global_id: i64,
    content_id: i64,
    version: Option<serde_json::Value>,
    artifact_type: Option<String>,
    group_id: Option<String>,
    artifact_id: Option<String>,
}

// ── Auth ──────────────────────────────────────────────────────────────────────

enum ApicurioAuth {
    None,
    Basic {
        username: zeroize::Zeroizing<String>,
        password: zeroize::Zeroizing<String>,
    },
    Bearer {
        token: zeroize::Zeroizing<String>,
    },
}

// ── Client ────────────────────────────────────────────────────────────────────

/// HTTP client for the [Apicurio Registry](https://www.apicur.io/registry/) v3 native API.
///
/// Implements [`SchemaRegistryClient`] using the `/apis/registry/v3/` REST API
/// endpoints.  Subject strings are parsed as `"{groupId}/{artifactId}"` (or
/// just `"{artifactId}"` to use the default group).
///
/// # Quick start
///
/// ```rust,no_run
/// use schemreg::apicurio::ApicurioSchemaRegistry;
/// use schemreg::SchemaRegistryClient;
///
/// # async fn run() -> schemreg::error::Result<()> {
/// let registry = ApicurioSchemaRegistry::new("http://localhost:8080")?;
/// let schema = registry.get_latest_schema("default/orders-value").await?;
/// println!("schema id = {:?}", schema.id);
/// # Ok(())
/// # }
/// ```
pub struct ApicurioSchemaRegistry {
    client: HttpClient,
    base_url: String,
    auth: ApicurioAuth,
    /// Ask the registry to inline referenced content on every content fetch.
    dereference: bool,
    /// Which identifier a schema ID names.
    id_kind: ApicurioIdKind,
}

impl ApicurioSchemaRegistry {
    /// Create a client with the given Apicurio Registry URL and no authentication.
    ///
    /// The URL should be the base URL of the registry server
    /// (e.g. `"http://localhost:8080"`).  The client automatically prepends
    /// `/apis/registry/v3` to all API paths.
    pub fn new(url: impl Into<String>) -> Result<Self> {
        Self::builder().url(url).build()
    }

    /// Create a builder for advanced configuration.
    pub fn builder() -> ApicurioSchemaRegistryBuilder {
        ApicurioSchemaRegistryBuilder::default()
    }

    // ── Internal helpers ──────────────────────────────────────────────────────

    fn api_url(&self, path: &str) -> String {
        format!("{}{}{}", self.base_url, API_PREFIX, path)
    }

    /// `references=DEREFERENCE` when the client was built with
    /// [`dereference_references`](ApicurioSchemaRegistryBuilder::dereference_references),
    /// as a query-string fragment ready to append.
    ///
    /// `sep` is `'?'` when the URL has no query yet and `'&'` when it does.
    fn dereference_param(&self, sep: char) -> &'static str {
        match (self.dereference, sep) {
            (false, _) => "",
            (true, '?') => "?references=DEREFERENCE",
            (true, _) => "&references=DEREFERENCE",
        }
    }

    /// Parse a subject string into an [`ArtifactId`] after validating it.
    ///
    /// Apicurio's two-dimensional address space means a subject is split into
    /// `{group}/{artifact}` **before** percent-encoding, so a subject such as
    /// `../secrets` would produce the path `/groups/../artifacts/secrets` — the
    /// `..` survives encoding (dots are deliberately preserved for names like
    /// `com.example.Order`) and can be collapsed by a proxy. Both components are
    /// therefore validated here, and every operation that builds an artifact
    /// path must go through this constructor rather than
    /// [`ArtifactId::from_subject`] directly.
    fn artifact_id(subject: &str) -> Result<ArtifactId> {
        validate_subject(subject)?;
        let id = ArtifactId::from_subject(subject);
        if id.group.is_empty() || id.artifact.is_empty() {
            return Err(SchemaRegError::config(
                "Apicurio subject must be '{group}/{artifact}' or '{artifact}' with \
                 non-empty components",
            ));
        }
        // Guard against a nested separator smuggling extra path segments, e.g.
        // "g/a/../../admin" — the artifact component keeps everything after the
        // first '/', so re-validate it on its own.
        validate_subject(&id.group)?;
        validate_subject(&id.artifact)?;
        Ok(id)
    }

    fn auth_header(&self) -> Option<zeroize::Zeroizing<String>> {
        match &self.auth {
            ApicurioAuth::None => None,
            ApicurioAuth::Basic { username, password } => {
                use base64::Engine as _;
                let creds =
                    zeroize::Zeroizing::new(format!("{}:{}", username.as_str(), password.as_str()));
                let encoded = zeroize::Zeroizing::new(
                    base64::engine::general_purpose::STANDARD.encode(creds.as_bytes()),
                );
                Some(zeroize::Zeroizing::new(format!(
                    "Basic {}",
                    encoded.as_str()
                )))
            }
            ApicurioAuth::Bearer { token } => Some(zeroize::Zeroizing::new(format!(
                "Bearer {}",
                token.as_str()
            ))),
        }
    }

    /// GET a JSON response from an Apicurio endpoint.
    async fn get_json<T: serde::de::DeserializeOwned>(&self, url: &str) -> Result<T> {
        let auth = self.auth_header();
        let auth_str = auth.as_deref().map(|z| z.as_str());
        let resp = self
            .client
            .request(
                "GET",
                url,
                &[("Accept", "application/json")],
                None,
                auth_str,
            )
            .await?;
        self.handle_json_response(resp.status, resp.content_type.as_deref(), &resp.body)
    }

    /// GET raw artifact content (schema bytes) from an Apicurio content endpoint.
    /// Returns the full [`HttpResponse`](crate::http::HttpResponse) so callers can
    /// read `X-Registry-*` headers.
    async fn get_content(&self, url: &str) -> Result<crate::http::HttpResponse> {
        let auth = self.auth_header();
        let auth_str = auth.as_deref().map(|z| z.as_str());
        let resp = self
            .client
            .request("GET", url, &[("Accept", "*/*")], None, auth_str)
            .await?;
        if !(200..300).contains(&resp.status) {
            return Err(self.status_error(resp.status, &resp.body));
        }
        Ok(resp)
    }

    /// POST a JSON body and decode a JSON response.
    async fn post_json<T: serde::de::DeserializeOwned>(&self, url: &str, body: &[u8]) -> Result<T> {
        let auth = self.auth_header();
        let auth_str = auth.as_deref().map(|z| z.as_str());
        let resp = self
            .client
            .request(
                "POST",
                url,
                &[
                    ("Accept", "application/json"),
                    ("Content-Type", "application/json"),
                ],
                Some(body),
                auth_str,
            )
            .await?;
        self.handle_json_response(resp.status, resp.content_type.as_deref(), &resp.body)
    }

    /// POST a raw content body (not JSON-wrapped) and decode a JSON response.
    ///
    /// `POST /search/versions` takes the schema text itself as the request
    /// body, with `Content-Type: */*`.
    async fn post_content<T: serde::de::DeserializeOwned>(
        &self,
        url: &str,
        content: &[u8],
        content_type: &str,
    ) -> Result<T> {
        let auth = self.auth_header();
        let auth_str = auth.as_deref().map(|z| z.as_str());
        let resp = self
            .client
            .request(
                "POST",
                url,
                &[
                    ("Accept", "application/json"),
                    ("Content-Type", content_type),
                ],
                Some(content),
                auth_str,
            )
            .await?;
        self.handle_json_response(resp.status, resp.content_type.as_deref(), &resp.body)
    }

    /// PUT a JSON body and decode a JSON response.
    async fn put_json<T: serde::de::DeserializeOwned>(&self, url: &str, body: &[u8]) -> Result<T> {
        let auth = self.auth_header();
        let auth_str = auth.as_deref().map(|z| z.as_str());
        let resp = self
            .client
            .request(
                "PUT",
                url,
                &[
                    ("Accept", "application/json"),
                    ("Content-Type", "application/json"),
                ],
                Some(body),
                auth_str,
            )
            .await?;
        self.handle_json_response(resp.status, resp.content_type.as_deref(), &resp.body)
    }

    /// DELETE and expect 204 No Content (or 200).
    async fn delete_no_content(&self, url: &str) -> Result<()> {
        let auth = self.auth_header();
        let auth_str = auth.as_deref().map(|z| z.as_str());
        let resp = self
            .client
            .request("DELETE", url, &[], None, auth_str)
            .await?;
        if (200..300).contains(&resp.status) {
            return Ok(());
        }
        Err(self.status_error(resp.status, &resp.body))
    }

    fn handle_json_response<T: serde::de::DeserializeOwned>(
        &self,
        status: u16,
        _content_type: Option<&str>,
        body: &[u8],
    ) -> Result<T> {
        if (200..300).contains(&status) {
            return serde_json::from_slice(body).map_err(|e| {
                SchemaRegError::invalid_state(format!("failed to parse Apicurio response: {e}"))
            });
        }
        Err(self.status_error(status, body))
    }

    /// Classify an error response.
    ///
    /// Apicurio reports a rule violation as `RuleViolationException` — HTTP 400
    /// on Registry 3.3 — whose detail separates a compatibility failure
    /// ("Incompatible artifact") from a validity one.
    fn status_error(&self, status: u16, body: &[u8]) -> SchemaRegError {
        let problem = serde_json::from_slice::<ApicurioError>(body).ok();
        let rule_violation = problem
            .as_ref()
            .and_then(|p| p.name.as_deref())
            .is_some_and(|name| name.contains("RuleViolation"));
        let msg = self.parse_error_body(body);
        match status {
            401 | 403 => SchemaRegError::auth(status, msg),
            _ if rule_violation => {
                let code = if msg.contains("ncompatib") {
                    error_code::INCOMPATIBLE_SCHEMA
                } else {
                    error_code::INVALID_SCHEMA
                };
                SchemaRegError::api_with_status(status, code, msg)
            }
            404 => SchemaRegError::api_with_status(status, error_code::SUBJECT_NOT_FOUND, msg),
            409 => SchemaRegError::api_with_status(status, 40902, msg),
            _ => SchemaRegError::http(status, msg),
        }
    }

    fn parse_error_body(&self, body: &[u8]) -> String {
        serde_json::from_slice::<ApicurioError>(body)
            .ok()
            .map(ApicurioError::into_message)
            .unwrap_or_else(|| {
                let preview = String::from_utf8_lossy(body);
                if preview.is_empty() {
                    "<empty>".to_string()
                } else {
                    preview.chars().take(256).collect()
                }
            })
    }

    /// The references stored with a schema, or none when the client asked for
    /// dereferenced content: that text already contains them.
    async fn references(&self, kind: &str, id: i64) -> Result<Vec<SchemaReference>> {
        if self.dereference {
            return Ok(Vec::new());
        }
        let stored: Vec<StoredReference> = self
            .get_json(&self.api_url(&format!("/ids/{kind}/{id}/references")))
            .await?;
        Self::parse_references(stored)
    }

    fn parse_references(stored: Vec<StoredReference>) -> Result<Vec<SchemaReference>> {
        stored
            .into_iter()
            .map(|r| {
                let artifact = ArtifactId {
                    group: r.group_id.unwrap_or_else(|| "default".to_string()),
                    artifact: r.artifact_id,
                };
                let subject = artifact.to_subject();
                // Apicurio versions are free-form strings; ours are numbers.
                let version = r
                    .version
                    .as_ref()
                    .and_then(Self::parse_version)
                    .ok_or_else(|| {
                        SchemaRegError::not_supported(format!(
                            "reference to '{subject}' names a version that is not a number; \
                         use dereference_references(true) to read this schema"
                        ))
                    })?;
                Ok(SchemaReference {
                    name: r.name.unwrap_or_default(),
                    subject,
                    version,
                })
            })
            .collect()
    }

    /// Build a [`Schema`] from a `/ids/globalIds/{id}` content response.
    ///
    /// That route is the only one that still reports anything about the schema
    /// in a header (`X-Registry-ArtifactType`, and only when asked). The global
    /// ID is not echoed, but it is the value we looked the schema up by, so it
    /// is known for certain. Subject and version are genuinely unavailable here
    /// and stay `None` rather than being guessed.
    fn schema_from_global_id_response(
        &self,
        resp: crate::http::HttpResponse,
        id: SchemaId,
        references: Vec<SchemaReference>,
    ) -> Result<Arc<Schema>> {
        let schema_type = self.artifact_type_from_headers(&resp);
        let schema_str = Self::content_as_utf8(&resp)?;

        Ok(Arc::new(Schema {
            id: Some(id),
            // Apicurio's native v3 API has no equivalent of a Confluent schema
            // GUID; its global ID is the only identifier it reports.
            guid: None,
            schema_type,
            schema: schema_str.into(),
            version: None,
            subject: None,
            references,
            metadata: None,
            rule_set: None,
        }))
    }

    /// Fetch a schema by `contentId`.
    ///
    /// `/ids/contentIds/{id}` returns the text with no artifact type (Registry
    /// 3.3 sets no `X-Registry-ArtifactType` there), so the type comes from a
    /// version that holds this content. Content can be shared by many
    /// versions, so subject and version stay `None`.
    async fn schema_by_content_id(&self, id: SchemaId) -> Result<Arc<Schema>> {
        let found: VersionSearchResults = self
            .get_json(&self.api_url(&format!(
                "/search/versions?contentId={}&limit=1",
                id.as_u32()
            )))
            .await?;
        let Some(hit) = found.versions.into_iter().next() else {
            return Err(SchemaRegError::api(
                error_code::SCHEMA_NOT_FOUND,
                format!("no Apicurio content with ID {id}"),
            ));
        };
        let url = self.api_url(&format!(
            "/ids/contentIds/{}{}",
            id.as_u32(),
            self.dereference_param('?')
        ));
        let (resp, references) = futures::future::try_join(
            self.get_content(&url),
            self.references("contentIds", i64::from(id.as_u32())),
        )
        .await?;
        Ok(Arc::new(Schema {
            id: Some(id),
            guid: None,
            schema_type: hit
                .artifact_type
                .as_deref()
                .map(str::parse::<SchemaType>)
                .transpose()?
                .unwrap_or(SchemaType::Avro),
            schema: Self::content_as_utf8(&resp)?.into(),
            version: None,
            subject: None,
            references,
            metadata: None,
            rule_set: None,
        }))
    }

    /// The artifact type from `X-Registry-ArtifactType`, defaulting to Avro.
    ///
    /// Avro is Apicurio's own default artifact type, so it is the right guess
    /// when the header is absent — but it *is* a guess, which is why the
    /// subject-addressed lookups read the type from version metadata instead.
    fn artifact_type_from_headers(&self, resp: &crate::http::HttpResponse) -> SchemaType {
        resp.headers
            .get(HDR_ARTIFACT_TYPE)
            .and_then(|s| s.parse::<SchemaType>().ok())
            .unwrap_or(SchemaType::Avro)
    }

    fn content_as_utf8(resp: &crate::http::HttpResponse) -> Result<String> {
        String::from_utf8(resp.body.to_vec()).map_err(|e| {
            SchemaRegError::wire_format(format!("invalid UTF-8 in Apicurio schema content: {e}"))
        })
    }

    /// The [`SchemaId`] for a version, in the configured [`ApicurioIdKind`].
    ///
    /// Apicurio numbers IDs as `int64` while the Confluent wire format carries
    /// a `u32`, so a registry that has outgrown 4 billion of them cannot be
    /// framed at all. Failing loudly beats truncating into a valid ID that
    /// points at a different schema.
    fn schema_id(&self, global_id: i64, content_id: i64) -> Result<SchemaId> {
        let (raw, kind) = match self.id_kind {
            ApicurioIdKind::ContentId => (content_id, "contentId"),
            ApicurioIdKind::GlobalId => (global_id, "globalId"),
        };
        u32::try_from(raw).map(SchemaId::from).map_err(|_| {
            SchemaRegError::invalid_state(format!(
                "Apicurio {kind} {raw} is outside the u32 range the Confluent wire \
                 format can carry"
            ))
        })
    }

    /// Resolve a version expression for the `/versions/{expr}` routes.
    ///
    /// [`SchemaVersion`] uses the Confluent convention where a negative value
    /// means "latest"; Apicurio spells that `branch=latest`.
    fn version_expression(version: SchemaVersion) -> String {
        if version.as_i32() < 0 {
            LATEST_VERSION_EXPRESSION.to_string()
        } else {
            percent_encode(&version.as_i32().to_string())
        }
    }

    /// Fetch one version's metadata, then the content of that concrete version.
    ///
    /// Registry v3 content responses carry no identity headers, so identity
    /// comes from metadata. The content is then read by the metadata's
    /// `globalId`, never by a second `branch=latest` that a concurrent
    /// registration could move: the ID and the text always belong together.
    async fn version_schema(
        &self,
        artifact: &ArtifactId,
        expression: &str,
        subject: &str,
    ) -> Result<Arc<Schema>> {
        let group = percent_encode(&artifact.group);
        let name = percent_encode(&artifact.artifact);

        let meta: VersionMetaData = self
            .get_json(&self.api_url(&format!(
                "/groups/{group}/artifacts/{name}/versions/{expression}"
            )))
            .await?;

        let url = self.api_url(&format!(
            "/ids/globalIds/{}{}",
            meta.global_id,
            self.dereference_param('?')
        ));
        let (content, references) = futures::future::try_join(
            self.get_content(&url),
            self.references("globalIds", meta.global_id),
        )
        .await?;

        let schema_type = meta
            .artifact_type
            .as_deref()
            .map(str::parse::<SchemaType>)
            .transpose()?
            .unwrap_or(SchemaType::Avro);

        // Prefer the identity the server reported over the one we asked with:
        // `branch=latest` resolves to a concrete version only server-side.
        let resolved_subject = match (&meta.group_id, &meta.artifact_id) {
            (Some(group), Some(name)) => Arc::from(format!("{group}/{name}").as_str()),
            _ => Arc::from(subject),
        };

        Ok(Arc::new(Schema {
            id: Some(self.schema_id(meta.global_id, meta.content_id)?),
            guid: None,
            schema_type,
            schema: Self::content_as_utf8(&content)?.into(),
            version: meta.version.as_ref().and_then(Self::parse_version),
            subject: Some(resolved_subject),
            references,
            metadata: None,
            rule_set: None,
        }))
    }

    /// Parse a version string or serde_json integer into [`SchemaVersion`].
    fn parse_version(v: &serde_json::Value) -> Option<SchemaVersion> {
        match v {
            serde_json::Value::String(s) => s.parse::<i32>().ok().map(SchemaVersion::new),
            serde_json::Value::Number(n) => n.as_i64().map(|n| SchemaVersion::new(n as i32)),
            _ => None,
        }
    }

    /// Convert [`SchemaReference`] slice to Apicurio's reference JSON format.
    fn to_reference_json(refs: &[SchemaReference]) -> Vec<ArtifactReferenceJson> {
        refs.iter()
            .map(|r| {
                let artifact = ArtifactId::from_subject(&r.subject);
                ArtifactReferenceJson {
                    group_id: Some(artifact.group),
                    artifact_id: artifact.artifact,
                    version: r.version.as_i32().to_string(),
                    name: r.name.clone(),
                }
            })
            .collect()
    }

    // ── Public operations (also called by SchemaRegistryClient impl) ──────────

    /// Retrieve the latest schema for the artifact identified by `subject`.
    ///
    /// Subject is parsed as `"{group}/{artifact}"` or `"{artifact}"` (default group).
    async fn get_latest_schema_impl(&self, subject: &str) -> Result<Arc<Schema>> {
        let artifact_id = Self::artifact_id(subject)?;
        self.version_schema(&artifact_id, LATEST_VERSION_EXPRESSION, subject)
            .await
    }

    /// Retrieve a specific version of the artifact.
    async fn get_schema_by_version_impl(
        &self,
        subject: &str,
        version: SchemaVersion,
    ) -> Result<Arc<Schema>> {
        let artifact_id = Self::artifact_id(subject)?;
        let expression = Self::version_expression(version);
        self.version_schema(&artifact_id, &expression, subject)
            .await
    }

    /// Register a schema and return its global ID.
    ///
    /// Uses `ifExists=FIND_OR_CREATE_VERSION` so the operation is idempotent:
    /// if the same content is already registered, the existing version is returned.
    async fn register_schema_impl(
        &self,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        references: &[SchemaReference],
    ) -> Result<SchemaId> {
        let artifact_id = Self::artifact_id(subject)?;
        let url = self.api_url(&format!(
            "/groups/{}/artifacts?ifExists=FIND_OR_CREATE_VERSION",
            percent_encode(&artifact_id.group),
        ));
        let refs = Self::to_reference_json(references);
        let content_type = schema_content_type(schema_type);
        let req = CreateArtifactRequest {
            artifact_id: &artifact_id.artifact,
            artifact_type: Some(schema_type.as_str()),
            first_version: CreateVersionWrapper {
                content: VersionContentRequest {
                    content: schema,
                    content_type,
                    references: refs,
                },
            },
        };
        let body = serde_json::to_vec(&req).map_err(|e| {
            SchemaRegError::invalid_state(format!("failed to serialise Apicurio request: {e}"))
        })?;
        let result: CreateArtifactResponse = self.post_json(&url, &body).await?;
        self.schema_id(result.version.global_id, result.version.content_id)
    }

    /// Check compatibility of a schema against the latest version of the artifact.
    async fn check_compatibility_impl(
        &self,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        references: &[SchemaReference],
    ) -> Result<bool> {
        let artifact_id = Self::artifact_id(subject)?;
        let url = self.api_url(&format!(
            "/groups/{}/artifacts/{}/versions/branch=latest/compatibility",
            percent_encode(&artifact_id.group),
            percent_encode(&artifact_id.artifact),
        ));
        let refs = Self::to_reference_json(references);
        let content_type = schema_content_type(schema_type);
        let req = serde_json::json!({
            "content": {
                "content": schema,
                "contentType": content_type,
                "references": refs,
            }
        });
        let body = serde_json::to_vec(&req).map_err(|e| {
            SchemaRegError::invalid_state(format!("failed to serialise compatibility request: {e}"))
        })?;
        let result: CompatibilityTestResult = self.post_json(&url, &body).await?;
        Ok(result.compatible)
    }

    /// The URL prefix that owns COMPATIBILITY rules for `subject`.
    ///
    /// An empty subject addresses the registry-wide default, matching the
    /// Confluent client's convention.
    fn rule_scope(&self, subject: &str) -> Result<String> {
        if subject.is_empty() {
            return Ok(self.api_url("/admin"));
        }
        let artifact_id = Self::artifact_id(subject)?;
        Ok(self.api_url(&format!(
            "/groups/{}/artifacts/{}",
            percent_encode(&artifact_id.group),
            percent_encode(&artifact_id.artifact),
        )))
    }

    /// POST a JSON body to an endpoint whose success answer is `204`.
    async fn post_no_content(&self, url: &str, body: &[u8]) -> Result<()> {
        let auth = self.auth_header();
        let auth_str = auth.as_deref().map(|z| z.as_str());
        let resp = self
            .client
            .request(
                "POST",
                url,
                &[
                    ("Accept", "application/json"),
                    ("Content-Type", "application/json"),
                ],
                Some(body),
                auth_str,
            )
            .await?;
        if (200..300).contains(&resp.status) {
            return Ok(());
        }
        Err(self.status_error(resp.status, &resp.body))
    }

    /// Look up an already-registered schema **without registering it**.
    ///
    /// Issues `POST /search/versions`, scoped to the subject's group and
    /// artifact, with the schema text as the request body. Returns `Ok(None)`
    /// when nothing matches — including when the artifact does not exist —
    /// so "not registered" is an ordinary outcome rather than an error to
    /// classify.
    ///
    /// The search is **not** canonicalised: a hit means the registry holds this
    /// exact content, which is what lets the returned [`Schema`] carry the
    /// caller's own schema text truthfully rather than a canonical form nobody
    /// asked for.
    ///
    /// Apicurio's content search does not match versions that carry artifact
    /// references ([apicurio-registry#6142]), so a lookup with references
    /// compares the artifact's newest versions one by one instead; see
    /// [`lookup_with_references`](Self::lookup_with_references).
    ///
    /// [apicurio-registry#6142]: https://github.com/Apicurio/apicurio-registry/issues/6142
    async fn lookup_schema_impl(
        &self,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        references: &[SchemaReference],
    ) -> Result<Option<Arc<Schema>>> {
        let artifact_id = Self::artifact_id(subject)?;
        if !references.is_empty() {
            return self
                .lookup_with_references(&artifact_id, subject, schema, schema_type, references)
                .await;
        }
        let url = self.api_url(&format!(
            "/search/versions?canonical=false&artifactType={}&groupId={}&artifactId={}&limit=1",
            schema_type.as_str(),
            percent_encode(&artifact_id.group),
            percent_encode(&artifact_id.artifact),
        ));

        let found: VersionSearchResults = match self
            .post_content(&url, schema.as_bytes(), schema_content_type(schema_type))
            .await
        {
            Ok(results) => results,
            // No such group or artifact is "not registered", not a failure.
            Err(e) if e.is_not_found() => return Ok(None),
            Err(e) => return Err(e),
        };

        let Some(hit) = found.versions.into_iter().next() else {
            return Ok(None);
        };

        self.found_schema(&hit, subject, schema, schema_type, Vec::new())
            .map(Some)
    }

    /// Find the version holding exactly `schema` and `references` among the
    /// artifact's newest [`MAX_REFERENCE_LOOKUP`] versions.
    ///
    /// Older versions are not searched; if there are any, a miss is reported
    /// as not supported rather than as "not registered".
    async fn lookup_with_references(
        &self,
        artifact: &ArtifactId,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        references: &[SchemaReference],
    ) -> Result<Option<Arc<Schema>>> {
        let url = self.api_url(&format!(
            "/search/versions?artifactType={}&groupId={}&artifactId={}\
             &orderby=globalId&order=desc&limit={MAX_REFERENCE_LOOKUP}",
            schema_type.as_str(),
            percent_encode(&artifact.group),
            percent_encode(&artifact.artifact),
        ));
        let found: VersionSearchResults = match self.get_json(&url).await {
            Ok(results) => results,
            Err(e) if e.is_not_found() => return Ok(None),
            Err(e) => return Err(e),
        };
        // Compare as Apicurio stores them: `a` and `default/a` are one artifact.
        let wanted: HashSet<_> = references.iter().map(reference_identity).collect();
        let searched = found.versions.len();
        for hit in found.versions {
            let content = self
                .get_content(&self.api_url(&format!("/ids/globalIds/{}", hit.global_id)))
                .await?;
            if content.body != schema.as_bytes() {
                continue;
            }
            let stored: Vec<StoredReference> = self
                .get_json(&self.api_url(&format!("/ids/globalIds/{}/references", hit.global_id)))
                .await?;
            let stored = Self::parse_references(stored)?;
            if stored
                .iter()
                .map(reference_identity)
                .collect::<HashSet<_>>()
                == wanted
            {
                return self
                    .found_schema(&hit, subject, schema, schema_type, stored)
                    .map(Some);
            }
        }
        if found.count.is_some_and(|total| total > searched as i64) {
            return Err(SchemaRegError::not_supported(format!(
                "'{subject}' has more than {MAX_REFERENCE_LOOKUP} versions and none of the \
                 newest matches; Apicurio cannot search for a schema with references"
            )));
        }
        Ok(None)
    }

    /// The [`Schema`] for a version whose stored text is exactly `schema`.
    fn found_schema(
        &self,
        hit: &SearchedVersion,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        references: Vec<SchemaReference>,
    ) -> Result<Arc<Schema>> {
        let schema_type = hit
            .artifact_type
            .as_deref()
            .map(str::parse::<SchemaType>)
            .transpose()?
            .unwrap_or(schema_type);
        let resolved_subject = match (&hit.group_id, &hit.artifact_id) {
            (Some(group), Some(name)) => Arc::from(format!("{group}/{name}").as_str()),
            _ => Arc::from(subject),
        };
        Ok(Arc::new(Schema {
            id: Some(self.schema_id(hit.global_id, hit.content_id)?),
            guid: None,
            schema_type,
            schema: Arc::from(schema),
            version: hit.version.as_ref().and_then(Self::parse_version),
            subject: Some(resolved_subject),
            references,
            metadata: None,
            rule_set: None,
        }))
    }

    /// Delete a single version of the artifact identified by `subject`.
    ///
    /// Apicurio has no soft-delete stage, so this is always permanent and the
    /// `permanent` flag of
    /// [`SchemaRegistryClient::delete_version`] is ignored.
    ///
    /// Version deletion is **disabled by default** in Apicurio Registry; a
    /// server without `apicurio.rest.deletion.artifact-version.enabled=true`
    /// answers `405 Method Not Allowed`, which surfaces as an
    /// [`Http`](SchemaRegError::Http) error with that status.
    pub async fn delete_artifact_version(
        &self,
        subject: &str,
        version: SchemaVersion,
    ) -> Result<()> {
        let artifact_id = Self::artifact_id(subject)?;
        let url = self.api_url(&format!(
            "/groups/{}/artifacts/{}/versions/{}",
            percent_encode(&artifact_id.group),
            percent_encode(&artifact_id.artifact),
            Self::version_expression(version),
        ));
        self.delete_no_content(&url).await
    }

    /// Delete the artifact (all its versions) identified by `subject`.
    pub async fn delete_artifact(&self, subject: &str) -> Result<()> {
        let artifact_id = Self::artifact_id(subject)?;
        let url = self.api_url(&format!(
            "/groups/{}/artifacts/{}",
            percent_encode(&artifact_id.group),
            percent_encode(&artifact_id.artifact),
        ));
        self.delete_no_content(&url).await
    }

    /// List all subjects, formatted as `"{groupId}/{artifactId}"`.
    ///
    /// Apicurio's search endpoint is paginated. This method follows pages of
    /// 500-artifact pages until the server reports no more results, or `max_results`
    /// entries have been collected, so it does **not** silently truncate at the
    /// first page the way a single bounded request would.
    ///
    /// `max_results` caps the total collected — pass [`usize::MAX`] to walk the
    /// whole registry. When the cap truncates the listing, a `WARN` is emitted
    /// naming the total the server reported.
    pub async fn list_subjects(&self, max_results: usize) -> Result<Vec<String>> {
        let mut out: Vec<String> = Vec::new();
        let mut offset = 0usize;
        let mut reported_total: Option<i64> = None;

        while out.len() < max_results {
            let limit = PAGE_SIZE.min(max_results - out.len());
            let url = self.api_url(&format!("/search/artifacts?limit={limit}&offset={offset}"));
            let page: ArtifactSearchResults = self.get_json(&url).await?;
            reported_total = page.count.or(reported_total);

            let returned = page.artifacts.len();
            if returned == 0 {
                break;
            }
            out.extend(page.artifacts.into_iter().map(|a| {
                let group = a.group_id.unwrap_or_else(|| DEFAULT_GROUP.to_string());
                format!("{group}/{}", a.artifact_id)
            }));
            offset += returned;

            // A short page means the server has nothing left to give.
            if returned < limit {
                break;
            }
        }

        if let Some(total) = reported_total
            && total > out.len() as i64
        {
            tracing::warn!(
                returned = out.len(),
                total,
                "list_subjects truncated by max_results — the registry reports more artifacts"
            );
        }
        Ok(out)
    }

    /// List all versions of the artifact identified by `subject`.
    ///
    /// Paginated in the same way as [`list_subjects`](Self::list_subjects):
    /// 500-version pages are followed until the artifact's version history
    /// is exhausted, so long-lived subjects are not truncated at 500 versions.
    pub async fn list_versions(&self, subject: &str) -> Result<Vec<SchemaVersion>> {
        let artifact_id = Self::artifact_id(subject)?;
        let group = percent_encode(&artifact_id.group);
        let artifact = percent_encode(&artifact_id.artifact);

        let mut versions: Vec<SchemaVersion> = Vec::new();
        let mut offset = 0usize;

        loop {
            let url = self.api_url(&format!(
                "/groups/{group}/artifacts/{artifact}/versions?limit={PAGE_SIZE}&offset={offset}"
            ));
            let page: ArtifactVersionList = self.get_json(&url).await?;
            let returned = page.versions.len();
            if returned == 0 {
                break;
            }
            for v in page.versions {
                if let Some(ver_val) = v.version
                    && let Some(sv) = Self::parse_version(&ver_val)
                {
                    versions.push(sv);
                }
            }
            offset += returned;

            if returned < PAGE_SIZE {
                break;
            }
            if let Some(total) = page.count
                && offset as i64 >= total
            {
                break;
            }
        }
        Ok(versions)
    }
}

impl fmt::Debug for ApicurioSchemaRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let auth_desc = match &self.auth {
            ApicurioAuth::None => "none",
            ApicurioAuth::Basic { .. } => "basic(***)",
            ApicurioAuth::Bearer { .. } => "bearer(***)",
        };
        f.debug_struct("ApicurioSchemaRegistry")
            .field("base_url", &self.base_url)
            .field("auth", &auth_desc)
            .finish()
    }
}

impl SchemaRegistryClient for ApicurioSchemaRegistry {
    async fn get_schema_by_id(&self, id: SchemaId) -> Result<Arc<Schema>> {
        match self.id_kind {
            ApicurioIdKind::GlobalId => {
                let url = self.api_url(&format!(
                    "/ids/globalIds/{}?returnArtifactType=true{}",
                    id.as_u32(),
                    self.dereference_param('&')
                ));
                let (resp, references) = futures::future::try_join(
                    self.get_content(&url),
                    self.references("globalIds", i64::from(id.as_u32())),
                )
                .await?;
                self.schema_from_global_id_response(resp, id, references)
            }
            ApicurioIdKind::ContentId => self.schema_by_content_id(id).await,
        }
    }

    async fn get_latest_schema(&self, subject: &str) -> Result<Arc<Schema>> {
        self.get_latest_schema_impl(subject).await
    }

    async fn get_schema_by_version(
        &self,
        subject: &str,
        version: SchemaVersion,
    ) -> Result<Arc<Schema>> {
        self.get_schema_by_version_impl(subject, version).await
    }

    async fn register_schema(
        &self,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        references: &[SchemaReference],
    ) -> Result<SchemaId> {
        self.register_schema_impl(subject, schema, schema_type, references)
            .await
    }

    fn check_compatibility<'a>(
        &'a self,
        subject: &'a str,
        schema: &'a str,
        schema_type: SchemaType,
        references: &'a [SchemaReference],
    ) -> impl std::future::Future<Output = Result<bool>> + Send + 'a {
        self.check_compatibility_impl(subject, schema, schema_type, references)
    }

    /// Delete every version of the artifact, reporting which ones went.
    ///
    /// Apicurio's `DELETE /groups/{g}/artifacts/{a}` is always permanent — there
    /// is no soft-delete stage — so `permanent` is ignored. The version list is
    /// read before the delete rather than fabricated afterwards; if that read
    /// fails the delete still proceeds and the list comes back empty, because
    /// the caller asked for a deletion, not for an inventory.
    async fn delete_subject<'a>(
        &'a self,
        subject: &'a str,
        _permanent: bool,
    ) -> Result<Vec<SchemaVersion>> {
        let versions = self.list_versions(subject).await.unwrap_or_default();
        self.delete_artifact(subject).await?;
        Ok(versions)
    }

    async fn delete_version<'a>(
        &'a self,
        subject: &'a str,
        version: SchemaVersion,
        _permanent: bool,
    ) -> Result<SchemaVersion> {
        self.delete_artifact_version(subject, version).await?;
        Ok(version)
    }

    fn lookup_schema<'a>(
        &'a self,
        subject: &'a str,
        schema: &'a str,
        schema_type: SchemaType,
        references: &'a [SchemaReference],
    ) -> impl std::future::Future<Output = Result<Option<Arc<Schema>>>> + Send + 'a {
        self.lookup_schema_impl(subject, schema, schema_type, references)
    }

    fn get_subjects(&self) -> impl std::future::Future<Output = Result<Vec<String>>> + Send + '_ {
        // Walk every page — the trait contract is "all subjects", not "the first page".
        self.list_subjects(usize::MAX)
    }

    fn get_versions<'a>(
        &'a self,
        subject: &'a str,
    ) -> impl std::future::Future<Output = Result<Vec<SchemaVersion>>> + Send + 'a {
        self.list_versions(subject)
    }

    async fn health_check(&self) -> Result<()> {
        // GET /search/artifacts?limit=1 is the lightest operation that verifies
        // connectivity and authentication without scanning all artifacts.
        let url = self.api_url("/search/artifacts?limit=1");
        self.get_json::<ArtifactSearchResults>(&url).await?;
        Ok(())
    }

    /// Set the COMPATIBILITY rule for an artifact, or the global default when
    /// `subject` is empty.
    ///
    /// An empty subject means the global default on the Confluent client too,
    /// so the two backends answer the same question the same way — Apicurio
    /// spells it `/admin/rules/COMPATIBILITY`.
    ///
    /// Apicurio separates *creating* a rule from *updating* one: `PUT` answers
    /// 404 when the rule has never been configured, which is the common case.
    /// A 404 is therefore followed by a `POST` that creates it, so a caller
    /// does not have to know whether this subject has been configured before.
    async fn set_compatibility(&self, subject: &str, level: CompatibilityLevel) -> Result<()> {
        let scope = self.rule_scope(subject)?;
        let req = RuleRequest {
            rule_type: COMPATIBILITY_RULE,
            config: level.as_str(),
        };
        let body = serde_json::to_vec(&req).map_err(|e| {
            SchemaRegError::invalid_state(format!(
                "failed to serialise compatibility rule request: {e}"
            ))
        })?;

        match self
            .put_json::<serde_json::Value>(&format!("{scope}/rules/{COMPATIBILITY_RULE}"), &body)
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if e.is_not_found() => {
                // The rule does not exist yet — create it.
                self.post_no_content(&format!("{scope}/rules"), &body).await
            }
            Err(e) => Err(e),
        }
    }

    /// Read the COMPATIBILITY rule for an artifact, or the global default when
    /// `subject` is empty.
    async fn get_compatibility(&self, subject: &str) -> Result<CompatibilityLevel> {
        let scope = self.rule_scope(subject)?;
        let resp: GetCompatibilityRuleResponse = self
            .get_json(&format!("{scope}/rules/{COMPATIBILITY_RULE}"))
            .await?;
        resp.config.parse()
    }
}

// ── Builder ───────────────────────────────────────────────────────────────────

/// Builder for [`ApicurioSchemaRegistry`].
///
/// ```rust,no_run
/// use schemreg::apicurio::ApicurioSchemaRegistry;
///
/// # fn main() -> schemreg::error::Result<()> {
/// let registry = ApicurioSchemaRegistry::builder()
///     .url("https://registry.example.com")
///     .bearer_token("my-token")
///     .build()?;
/// # Ok(())
/// # }
/// ```
#[must_use = "a builder does nothing until `build` is called"]
pub struct ApicurioSchemaRegistryBuilder {
    urls: Vec<String>,
    auth: ApicurioAuth,
    request_timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
    /// Trust anchors, client identity, protocol floor.
    tls: TlsSettings,
    /// Maximum idle connections per host kept in the connection pool.
    pool_max_idle_per_host: Option<usize>,
    /// Retry behaviour for transient failures.
    retry_policy: RetryPolicy,
    /// Hard ceiling on concurrent in-flight requests.
    max_concurrent_requests: Option<usize>,
    /// Ask the registry to inline referenced content on every content fetch.
    dereference: bool,
    id_kind: ApicurioIdKind,
}

impl Default for ApicurioSchemaRegistryBuilder {
    fn default() -> Self {
        Self {
            urls: Vec::new(),
            auth: ApicurioAuth::None,
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
            connect_timeout: None,
            tls: TlsSettings::default(),
            pool_max_idle_per_host: None,
            retry_policy: RetryPolicy::default(),
            max_concurrent_requests: None,
            dereference: false,
            id_kind: ApicurioIdKind::default(),
        }
    }
}

impl ApicurioSchemaRegistryBuilder {
    /// Ask the registry to inline referenced schemas into the content it
    /// returns (`?references=DEREFERENCE`).
    ///
    /// By default a schema comes back as registered, with its references listed
    /// in [`Schema::references`](crate::Schema::references), and the decoders
    /// fetch those as they do on Confluent. Dereferencing moves that work
    /// server-side: one self-contained text, no further requests, and
    /// `references` stays empty.
    ///
    /// **Off by default**, because it changes the bytes you get back. The
    /// returned text is no longer the text that was registered, so it is the
    /// wrong input for re-registering a schema elsewhere or for computing a
    /// fingerprint. Turn it on for consumers; leave it off for tooling that
    /// copies schemas between registries.
    ///
    /// Applies to both `get_schema_by_id` and the subject-addressed lookups.
    pub fn dereference_references(mut self, dereference: bool) -> Self {
        self.dereference = dereference;
        self
    }

    /// Choose which Apicurio identifier schema IDs name (default:
    /// [`ApicurioIdKind::ContentId`], as Apicurio 3's serdes write).
    ///
    /// Set [`ApicurioIdKind::GlobalId`] to read records written by Apicurio 2
    /// serdes on their defaults, or by producers configured with
    /// `apicurio.registry.use-id=globalId`.
    pub fn id_kind(mut self, kind: ApicurioIdKind) -> Self {
        self.id_kind = kind;
        self
    }

    /// Set the registry URL (required, unless [`urls`](Self::urls) is used).
    pub fn url(mut self, url: impl Into<String>) -> Self {
        self.urls = vec![url.into()];
        self
    }

    /// Set several URLs of **one** registry cluster.
    ///
    /// A request goes to the endpoint that answered last. If that one is
    /// unreachable or answers 5xx, the others are tried at once, before any
    /// retry delay. A 429 is not a reason to switch. Every endpoint receives
    /// the credentials, so all of them must meet the HTTPS requirement. The
    /// connect timeout defaults to 5 seconds when there is more than one.
    ///
    /// Never list independent registries: the same ID names different schemas
    /// in each.
    pub fn urls<U: Into<String>>(mut self, urls: impl IntoIterator<Item = U>) -> Self {
        self.urls = urls.into_iter().map(Into::into).collect();
        self
    }

    /// Build an [`ApicurioSchemaRegistryBuilder`] from environment variables.
    ///
    /// Reads the following variables:
    /// - `APICURIO_REGISTRY_URL` (required; a comma-separated list for a cluster, see
    ///   [`urls`](Self::urls))
    /// - `APICURIO_REGISTRY_USERNAME` + `APICURIO_REGISTRY_PASSWORD` → basic auth
    /// - `APICURIO_REGISTRY_BEARER_TOKEN` → bearer token auth
    ///
    /// If both basic-auth and bearer-token variables are set, bearer token
    /// takes precedence.
    pub fn from_env() -> Result<Self> {
        let url = std::env::var("APICURIO_REGISTRY_URL").map_err(|_| {
            SchemaRegError::config("APICURIO_REGISTRY_URL environment variable is required")
        })?;

        let mut builder = Self::default().urls(split_urls(&url));

        if let Ok(token) = std::env::var("APICURIO_REGISTRY_BEARER_TOKEN") {
            builder = builder.bearer_token(token);
        } else if let (Ok(user), Ok(pass)) = (
            std::env::var("APICURIO_REGISTRY_USERNAME"),
            std::env::var("APICURIO_REGISTRY_PASSWORD"),
        ) {
            builder = builder.basic_auth(user, pass);
        }

        Ok(builder)
    }

    /// Set basic authentication credentials.
    pub fn basic_auth(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.auth = ApicurioAuth::Basic {
            username: zeroize::Zeroizing::new(username.into()),
            password: zeroize::Zeroizing::new(password.into()),
        };
        self
    }

    /// Set a bearer token for authentication.
    pub fn bearer_token(mut self, token: impl Into<String>) -> Self {
        self.auth = ApicurioAuth::Bearer {
            token: zeroize::Zeroizing::new(token.into()),
        };
        self
    }

    /// Set the HTTP request timeout.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }

    /// Set the TCP connection establishment timeout.
    ///
    /// Separate from the per-request timeout; controls how long the client
    /// waits before giving up on the initial TCP handshake.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// Trust an additional root CA, on top of the operating system's trust
    /// store — the usual setup for a registry behind an internal PKI. Call it
    /// once per CA.
    ///
    /// ```rust,no_run
    /// # fn f() -> Result<(), Box<dyn std::error::Error>> {
    /// use schemreg::{ApicurioSchemaRegistry, tls::Certificate};
    ///
    /// let registry = ApicurioSchemaRegistry::builder()
    ///     .url("https://registry.internal:8081")
    ///     .add_root_certificate(Certificate::from_pem(&std::fs::read("ca.pem")?)?)
    ///     .build()?;
    /// # let _ = registry; Ok(()) }
    /// ```
    pub fn add_root_certificate(mut self, cert: crate::tls::Certificate) -> Self {
        self.tls.extra_roots.push(cert);
        self
    }

    /// Trust **only** these root CAs and ignore the operating system's trust
    /// store — for a registry that must never be reached through a publicly
    /// trusted certificate. Cannot be combined with
    /// [`add_root_certificate`](Self::add_root_certificate).
    pub fn trust_only_root_certificates(
        mut self,
        certs: impl IntoIterator<Item = crate::tls::Certificate>,
    ) -> Self {
        self.tls.only_roots = Some(certs.into_iter().collect());
        self
    }

    /// Present a client certificate for mutual TLS. Build it with
    /// [`Identity::from_pem`](crate::tls::Identity::from_pem) from a PEM
    /// bundle holding the certificate chain and the private key.
    pub fn identity(mut self, identity: crate::tls::Identity) -> Self {
        self.tls.identity = Some(identity);
        self
    }

    /// Refuse to connect over anything older than TLS 1.3. The default floor
    /// is TLS 1.2, the oldest version rustls implements.
    pub fn require_tls13(mut self) -> Self {
        self.tls.require_tls13 = true;
        self
    }

    /// Override the retry policy for transient failures.
    ///
    /// The default retries 3 times with jittered exponential back-off and
    /// honours `Retry-After`. Pass [`RetryPolicy::none()`] when the calling
    /// layer already implements retry, so the two do not multiply.
    ///
    /// ```rust,no_run
    /// # use std::time::Duration;
    /// # use schemreg::RetryPolicy;
    /// let policy = RetryPolicy::new()
    ///     .max_retries(5)
    ///     .base_backoff(Duration::from_millis(50));
    /// ```
    pub fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = policy;
        self
    }

    /// Cap the number of requests this client may have in flight at once.
    ///
    /// Coalescing already collapses concurrent misses for the *same* schema ID
    /// to one request. This bounds the other case: a cold start that fans out to
    /// thousands of *distinct* IDs, where each miss opens its own socket. Excess
    /// callers wait for a permit rather than for a file descriptor.
    pub fn max_concurrent_requests(mut self, max: usize) -> Self {
        self.max_concurrent_requests = Some(max);
        self
    }

    /// Set the maximum number of idle connections kept per host in the pool.
    ///
    /// Set to `0` to disable connection reuse entirely. The default (unset)
    /// uses reqwest's built-in pool limit.
    pub fn pool_max_idle_per_host(mut self, n: usize) -> Self {
        self.pool_max_idle_per_host = Some(n);
        self
    }

    /// Build the [`ApicurioSchemaRegistry`] client.
    pub fn build(self) -> Result<ApicurioSchemaRegistry> {
        self.build_inner(None)
    }

    /// Build a client with short-lived bearer credentials. Requires HTTPS,
    /// disables redirects and rejects other authentication settings.
    pub fn build_with_token_provider(
        self,
        provider: crate::TokenProvider,
    ) -> Result<ApicurioSchemaRegistry> {
        self.build_inner(Some(Box::new(provider)))
    }

    fn build_inner(
        self,
        provider: Option<Box<crate::TokenProvider>>,
    ) -> Result<ApicurioSchemaRegistry> {
        let has_credentials = !matches!(self.auth, ApicurioAuth::None);
        let endpoints = check_endpoints(self.urls, has_credentials)?;
        if let Some(provider) = &provider {
            for url in &endpoints {
                provider.validate(url, has_credentials)?;
            }
        }
        let base_url = endpoints[0].clone();
        let client = HttpClient::with_config(HttpClientConfig {
            endpoints,
            provider,
            timeout: self.request_timeout,
            connect_timeout: self.connect_timeout,
            tls: self.tls,
            pool_max_idle_per_host: self.pool_max_idle_per_host,
            retry_policy: self.retry_policy,
            max_concurrent_requests: self.max_concurrent_requests,
        })?;
        Ok(ApicurioSchemaRegistry {
            client,
            base_url,
            auth: self.auth,
            dereference: self.dereference,
            id_kind: self.id_kind,
        })
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn reference_identity(r: &SchemaReference) -> (String, String, i32) {
    (
        r.name.clone(),
        ArtifactId::from_subject(&r.subject).to_subject(),
        r.version.as_i32(),
    )
}

/// Map [`SchemaType`] to the MIME content type used in Apicurio's
/// `VersionContent.contentType` field.
fn schema_content_type(schema_type: SchemaType) -> &'static str {
    match schema_type {
        SchemaType::Avro | SchemaType::Json => "application/json",
        SchemaType::Protobuf => "application/x-protobuf",
    }
}

impl fmt::Debug for ApicurioSchemaRegistryBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let auth_desc = match &self.auth {
            ApicurioAuth::None => "none",
            ApicurioAuth::Basic { .. } => "basic(***)",
            ApicurioAuth::Bearer { .. } => "bearer(***)",
        };
        f.debug_struct("ApicurioSchemaRegistryBuilder")
            .field("urls", &self.urls)
            .field("auth", &auth_desc)
            .field("request_timeout", &self.request_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("tls", &self.tls.describe())
            .field("pool_max_idle_per_host", &self.pool_max_idle_per_host)
            .field("dereference", &self.dereference)
            .finish()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::http::{normalize_url, reject_embedded_credentials};

    #[test]
    fn test_artifact_id_subject_roundtrip() {
        let id = ArtifactId::from_subject("default/orders-value");
        assert_eq!(id.group, "default");
        assert_eq!(id.artifact, "orders-value");
        assert_eq!(id.to_subject(), "default/orders-value");
    }

    #[test]
    fn test_artifact_id_bare_subject_uses_default_group() {
        let id = ArtifactId::from_subject("orders-value");
        assert_eq!(id.group, "default");
        assert_eq!(id.artifact, "orders-value");
    }

    #[test]
    fn test_artifact_id_custom_group() {
        let id = ArtifactId::from_subject("production/payments-key");
        assert_eq!(id.group, "production");
        assert_eq!(id.artifact, "payments-key");
        assert_eq!(id.to_subject(), "production/payments-key");
    }

    #[test]
    fn test_schema_content_type() {
        assert_eq!(schema_content_type(SchemaType::Avro), "application/json");
        assert_eq!(schema_content_type(SchemaType::Json), "application/json");
        assert_eq!(
            schema_content_type(SchemaType::Protobuf),
            "application/x-protobuf"
        );
    }

    #[test]
    fn test_debug_masks_credentials() {
        let registry = ApicurioSchemaRegistry {
            client: HttpClient::with_config(HttpClientConfig::default()).unwrap(),
            base_url: "http://localhost:8080".to_string(),
            auth: ApicurioAuth::Bearer {
                token: zeroize::Zeroizing::new("secret".to_string()),
            },
            dereference: false,
            id_kind: ApicurioIdKind::default(),
        };
        let dbg = format!("{registry:?}");
        assert!(dbg.contains("bearer(***)"));
        assert!(!dbg.contains("secret"));
    }

    #[test]
    fn test_normalize_url_strips_trailing_slash() {
        assert_eq!(
            normalize_url("http://localhost:8080/".to_string()).unwrap(),
            "http://localhost:8080"
        );
        assert_eq!(
            normalize_url("http://localhost:8080".to_string()).unwrap(),
            "http://localhost:8080"
        );
    }

    #[test]
    fn test_reject_embedded_credentials() {
        assert!(reject_embedded_credentials("http://user:pass@localhost:8080").is_err());
        assert!(reject_embedded_credentials("http://localhost:8080").is_ok());
    }

    #[test]
    fn test_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<ApicurioSchemaRegistry>();
    }
}
