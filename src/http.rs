//! Shared async HTTP client used by Confluent and Apicurio registry connectors.

#[cfg(feature = "apicurio")]
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use reqwest::Client;
use tokio::sync::Semaphore;
use tokio::time::sleep;
use tracing::Instrument;

use crate::error::{Result, SchemaRegError};
use crate::retry::RetryPolicy;

/// Hard cap on response body size (16 MiB).
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

/// Hard cap on request body size to prevent accidental oversized schema registrations (4 MiB).
const MAX_REQUEST_BODY_BYTES: usize = 4 * 1024 * 1024;

/// Connect timeout when several endpoints are configured and none was set.
const FAILOVER_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum number of HTTP redirects followed for a single request.
const MAX_REDIRECTS: usize = 3;

/// `User-Agent` sent on every request.
///
/// Registries and the proxies in front of them attribute load and rate limits
/// per client; an unset agent shows up as an anonymous blob in their logs.
const USER_AGENT: &str = concat!("schemreg/", env!("CARGO_PKG_VERSION"));

/// An HTTP response returned by [`HttpClient::request`].
pub(crate) struct HttpResponse {
    pub status: u16,
    pub content_type: Option<String>,
    /// Zero-copy body bytes — shares the underlying allocation from the read loop.
    pub body: Bytes,
    /// Server-dictated retry delay in milliseconds (from a `Retry-After` header).
    pub retry_after_ms: Option<u64>,
    /// All response headers, with names lowercased for case-insensitive lookup.
    /// Only populated when the `apicurio` feature is enabled.
    #[cfg(feature = "apicurio")]
    pub headers: HashMap<String, String>,
}

/// Returns `true` if the HTTP status code warrants a retry.
fn is_retryable_status(status: u16) -> bool {
    // 429 Too Many Requests, 500–599 server errors
    status == 429 || (500..600).contains(&status)
}

/// Parse an RFC 9110 §10.2.3 `Retry-After` value into a delay in milliseconds.
///
/// Both forms are accepted:
/// - **delta-seconds** — `Retry-After: 120`
/// - **HTTP-date** — `Retry-After: Wed, 21 Oct 2015 07:28:00 GMT`
///
/// The date form is converted to a delay relative to the local clock. A date in
/// the past yields `Some(0)` (retry immediately) rather than `None`, because the
/// server did signal a retry — it simply named a moment that has already passed,
/// which is what clock skew looks like.
///
/// Returns `None` only when the value parses as neither form.
fn parse_retry_after_ms(value: &str) -> Option<u64> {
    let value = value.trim();

    // delta-seconds is by far the common case; try it first.
    if let Ok(secs) = value.parse::<u64>() {
        return Some(secs.saturating_mul(1_000));
    }

    let target = parse_http_date_unix_secs(value)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs() as i64;
    Some((target - now).max(0) as u64 * 1_000)
}

/// Parse an IMF-fixdate (`Sun, 06 Nov 1994 08:49:37 GMT`) into a Unix timestamp.
///
/// RFC 9110 also permits two obsolete formats. They are deliberately not
/// supported: no schema registry emits them, and accepting a looser grammar for
/// a value that controls how long we sleep is not a trade worth making. An
/// unparseable value falls back to the policy's own back-off.
fn parse_http_date_unix_secs(value: &str) -> Option<i64> {
    // "Sun, 06 Nov 1994 08:49:37 GMT" — fixed width, so index rather than split.
    let b = value.as_bytes();
    if b.len() != 29 || !value.ends_with(" GMT") || b[3] != b',' || b[4] != b' ' {
        return None;
    }

    let num = |lo: usize, hi: usize| -> Option<i64> { value.get(lo..hi)?.parse::<i64>().ok() };

    let day = num(5, 7)?;
    let year = num(12, 16)?;
    let hour = num(17, 19)?;
    let min = num(20, 22)?;
    let sec = num(23, 25)?;

    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let month_name = value.get(8..11)?;
    let month = MONTHS.iter().position(|m| *m == month_name)? as i64 + 1;

    if !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
        // Leap seconds are legal in the grammar.
        || !(0..=60).contains(&sec)
    {
        return None;
    }

    Some(days_from_civil(year, month, day) * 86_400 + hour * 3_600 + min * 60 + sec)
}

/// Days since 1970-01-01 for a proleptic-Gregorian date.
///
/// Howard Hinnant's `days_from_civil`, the standard branch-free formulation
/// also used by `<chrono>` and the C++20 calendar library. Correct for every
/// year representable in `i64`, including the 100/400 leap-year exceptions.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400; // [0, 399]
    let mp = (month + 9) % 12; // Mar = 0 … Feb = 11
    let doy = (153 * mp + 2) / 5 + day - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    era * 146_097 + doe - 719_468
}

/// Configuration for building an [`HttpClient`].
///
/// Used by [`HttpClient::with_config`]. Extend this struct when new connection
/// options are needed so call sites only need to set the fields they care about.
#[derive(Default)]
pub(crate) struct HttpClientConfig {
    /// Base URLs of one registry cluster, from [`check_endpoints`]. Callers
    /// build request URLs on the first; the client swaps in the others.
    pub endpoints: Vec<String>,
    pub provider: Option<Box<crate::TokenProvider>>,
    /// Request timeout (applies to the entire request including redirect follows).
    pub timeout: Option<Duration>,
    /// Connection timeout (TCP handshake + TLS negotiation only).
    ///
    /// Set this shorter than `timeout` to fail-fast on network partitions
    /// without reducing read timeouts on large schema payloads.
    pub connect_timeout: Option<Duration>,
    /// Trust anchors, client identity and protocol floor.
    pub tls: TlsSettings,
    /// Maximum idle connections per host kept in the pool.
    ///
    /// `None` means the reqwest default (no per-host limit). Set to `0` to
    /// disable connection pooling entirely for a given host.
    pub pool_max_idle_per_host: Option<usize>,
    /// Retry behaviour for transient failures.
    pub retry_policy: RetryPolicy,
    /// Hard ceiling on requests in flight from this client at any moment.
    ///
    /// `None` leaves concurrency bounded only by the caller and the connection
    /// pool. Set this when a cold start could fan out to thousands of *distinct*
    /// schema IDs at once — coalescing collapses same-ID bursts, but nothing
    /// otherwise bounds distinct-ID bursts, and each one opens a socket.
    pub max_concurrent_requests: Option<usize>,
}

/// Map a reqwest failure to `Tls` when rustls refused the handshake, else
/// `Network`.
///
/// The distinction is the retry contract: a connection reset is transient, an
/// untrusted certificate is not. rustls surfaces as an `io::Error` wrapping a
/// `rustls::Error` somewhere down the source chain, and `io::Error::source`
/// skips its own payload, so the walk looks inside it explicitly.
fn classify_transport(err: reqwest::Error) -> SchemaRegError {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&err);
    while let Some(e) = cause {
        let inner = e
            .downcast_ref::<std::io::Error>()
            .and_then(|io| io.get_ref())
            .map(|payload| payload as &(dyn std::error::Error + 'static));
        if e.is::<rustls::Error>() || inner.is_some_and(|p| p.is::<rustls::Error>()) {
            return SchemaRegError::Tls(crate::error::ArcError::new(err));
        }
        cause = inner.or_else(|| e.source());
    }
    SchemaRegError::network(err)
}

/// TLS settings shared by every reqwest-backed builder.
///
/// The default is rustls on aws-lc-rs with the platform verifier: the
/// operating system's trust store, and its revocation checking where the OS
/// provides one.
#[derive(Default)]
pub(crate) struct TlsSettings {
    /// CAs trusted *in addition to* the platform roots.
    pub extra_roots: Vec<reqwest::Certificate>,
    /// CAs trusted *instead of* the platform roots.
    pub only_roots: Option<Vec<reqwest::Certificate>>,
    /// Client identity for mutual TLS.
    pub identity: Option<reqwest::Identity>,
    /// Refuse anything below TLS 1.3.
    pub require_tls13: bool,
}

impl TlsSettings {
    /// Builder-friendly summary for `Debug` impls: never prints key material.
    pub(crate) fn describe(&self) -> String {
        let trust = match &self.only_roots {
            Some(only) => format!("only {} root(s)", only.len()),
            None if self.extra_roots.is_empty() => "platform".to_string(),
            None => format!("platform + {} root(s)", self.extra_roots.len()),
        };
        format!(
            "{trust}{}{}",
            if self.identity.is_some() {
                ", mTLS"
            } else {
                ""
            },
            if self.require_tls13 {
                ", TLS 1.3 only"
            } else {
                ""
            }
        )
    }

    fn apply(self, mut builder: reqwest::ClientBuilder) -> Result<reqwest::ClientBuilder> {
        match self.only_roots {
            Some(_) if !self.extra_roots.is_empty() => {
                return Err(SchemaRegError::config(
                    "both `add_root_certificate` and `trust_only_root_certificates` were set — \
                     choose one: add to the platform roots, or replace them",
                ));
            }
            Some(only) => builder = builder.tls_certs_only(only),
            None if !self.extra_roots.is_empty() => {
                builder = builder.tls_certs_merge(self.extra_roots);
            }
            None => {}
        }
        if let Some(identity) = self.identity {
            builder = builder.identity(identity);
        }
        if self.require_tls13 {
            builder = builder.tls_version_min(reqwest::tls::Version::TLS_1_3);
        }
        Ok(builder)
    }
}

/// Async HTTP client used by the schema registry connectors.
///
/// Backed by [`reqwest::Client`], which provides connection pooling, automatic
/// redirect following, TLS via rustls, and configurable request timeouts.
pub(crate) struct HttpClient {
    endpoints: Vec<String>,
    /// Index of the endpoint that answered last; requests start there.
    active: AtomicUsize,
    provider: Option<Box<crate::TokenProvider>>,
    client: Client,
    retry_policy: RetryPolicy,
    /// Permits gating outbound requests, when a ceiling was configured.
    concurrency: Option<Arc<Semaphore>>,
}

impl HttpClient {
    /// Build a client with full transport configuration.
    ///
    pub fn with_config(config: HttpClientConfig) -> Result<Self> {
        let mut builder = Client::builder()
            .user_agent(USER_AGENT)
            // Schema registries never legitimately need a long redirect chain.
            // Bounding it low limits SSRF-style redirect pivots and keeps a
            // misconfigured proxy loop from burning the request timeout.
            // reqwest additionally strips `Authorization` on cross-origin
            // redirects, so credentials do not follow a hostile `Location`.
            .redirect(if config.provider.is_some() {
                reqwest::redirect::Policy::none()
            } else {
                reqwest::redirect::Policy::limited(MAX_REDIRECTS)
            });
        if let Some(t) = config.timeout {
            builder = builder.timeout(t);
        }
        // An unreachable host would otherwise use up the whole request timeout
        // before the next endpoint gets its turn.
        let connect_timeout = config
            .connect_timeout
            .or_else(|| (config.endpoints.len() > 1).then_some(FAILOVER_CONNECT_TIMEOUT));
        if let Some(ct) = connect_timeout {
            builder = builder.connect_timeout(ct);
        }
        builder = config.tls.apply(builder)?;
        if let Some(n) = config.pool_max_idle_per_host {
            builder = builder.pool_max_idle_per_host(n);
        }
        let client = builder
            .build()
            .map_err(|e| SchemaRegError::config(format!("failed to build HTTP client: {e}")))?;
        let concurrency = config
            .max_concurrent_requests
            .filter(|n| *n > 0)
            .map(|n| Arc::new(Semaphore::new(n)));
        Ok(Self {
            endpoints: config.endpoints,
            active: AtomicUsize::new(0),
            client,
            provider: config.provider,
            retry_policy: config.retry_policy,
            concurrency,
        })
    }

    /// Execute an HTTP request and return the response.
    ///
    /// `extra_headers` are appended after the standard headers.  
    /// `body` is sent as the request body (no body is sent when `None`).  
    /// `auth_header` is added as the `Authorization` header when present.
    ///
    /// The response body is streamed via [`reqwest::Response::chunk`].
    /// If `Content-Length` declares more than [`MAX_BODY_BYTES`] the request
    /// is rejected *before* reading any body data. During streaming, reading
    /// stops as soon as the accumulated size exceeds [`MAX_BODY_BYTES`],
    /// returning an error without buffering the full oversized response.
    ///
    /// Transient failures (5xx status codes, 429 Too Many Requests, and
    /// network-level errors) are retried according to the configured
    /// [`RetryPolicy`]. When a concurrency ceiling is configured, the permit is
    /// held for the whole logical request including retries.
    ///
    /// Retrying is safe for every request this crate issues, including the
    /// `POST`s: registering a schema and testing compatibility are both
    /// idempotent server-side — re-registering identical content returns the
    /// existing ID rather than creating a second version. A caller adding new
    /// non-idempotent operations must revisit that.
    pub async fn request(
        &self,
        method: &str,
        url: &str,
        extra_headers: &[(&str, &str)],
        body: Option<&[u8]>,
        auth_header: Option<&str>,
    ) -> Result<HttpResponse> {
        // Hold the concurrency permit across every attempt of this logical
        // request: releasing it between retries would let a queued request slip
        // in and defeat the ceiling exactly when the server is struggling.
        let _permit = match &self.concurrency {
            Some(sem) => Some(sem.acquire().await.map_err(|_| {
                SchemaRegError::invalid_state("HTTP concurrency limiter was closed")
            })?),
            None => None,
        };

        let span = tracing::debug_span!(
            "schemreg.registry.request",
            http.request.method = method,
            schemreg.attempt = tracing::field::Empty,
            http.response.status_code = tracing::field::Empty,
            schemreg.outcome = tracing::field::Empty,
        );
        let result = self
            .request_retrying(method, url, extra_headers, body, auth_header)
            .instrument(span.clone())
            .await;
        if let Ok(resp) = &result {
            span.record("http.response.status_code", resp.status);
        }
        span.record("schemreg.outcome", crate::stats::outcome(&result));
        result
    }

    async fn request_retrying(
        &self,
        method: &str,
        url: &str,
        extra_headers: &[(&str, &str)],
        body: Option<&[u8]>,
        auth_header: Option<&str>,
    ) -> Result<HttpResponse> {
        let max_retries = self.retry_policy.max_retries_value();
        let mut attempt = 0u32;
        loop {
            tracing::Span::current().record("schemreg.attempt", attempt + 1);
            match self
                .request_any(method, url, extra_headers, body, auth_header)
                .await
            {
                Ok(resp) if is_retryable_status(resp.status) && attempt < max_retries => {
                    let delay = self.retry_policy.delay_for(attempt, resp.retry_after_ms);
                    tracing::warn!(
                        name: "schemreg.retry",
                        status = resp.status,
                        attempt,
                        delay_ms = delay.as_millis() as u64,
                        server_directed = resp.retry_after_ms.is_some(),
                        url,
                        "transient HTTP error — retrying"
                    );
                    sleep(delay).await;
                    attempt += 1;
                }
                Ok(resp) => return Ok(resp),
                Err(e) if e.is_retryable() && attempt < max_retries => {
                    let delay = self.retry_policy.delay_for(attempt, None);
                    tracing::warn!(
                        name: "schemreg.retry",
                        error = %e,
                        attempt,
                        delay_ms = delay.as_millis() as u64,
                        url,
                        "transient request failure — retrying"
                    );
                    sleep(delay).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// One attempt: ask each endpoint in turn, starting with the one that
    /// answered last, until one is neither unreachable nor failing (5xx).
    ///
    /// Everything else is an answer. In particular 429 is not a reason to move
    /// on: spreading a client that was told to slow down over the rest of the
    /// cluster is the opposite of what the server asked for.
    async fn request_any(
        &self,
        method: &str,
        url: &str,
        extra_headers: &[(&str, &str)],
        body: Option<&[u8]>,
        auth_header: Option<&str>,
    ) -> Result<HttpResponse> {
        let count = self.endpoints.len();
        let suffix = self
            .endpoints
            .first()
            .and_then(|e| url.strip_prefix(e.as_str()));
        let Some(suffix) = suffix.filter(|_| count > 1) else {
            return self
                .request_once(method, url, extra_headers, body, auth_header)
                .await;
        };
        let start = self.active.load(Ordering::Relaxed);
        let mut tried = 0;
        loop {
            let index = (start + tried) % count;
            let endpoint = &self.endpoints[index];
            let result = self
                .request_once(
                    method,
                    &format!("{endpoint}{suffix}"),
                    extra_headers,
                    body,
                    auth_header,
                )
                .await;
            let failed = match &result {
                Ok(resp) => (500..600).contains(&resp.status),
                Err(e) => matches!(e, SchemaRegError::Network(_)),
            };
            tried += 1;
            if !failed {
                self.active.store(index, Ordering::Relaxed);
                return result;
            }
            if tried == count {
                return result;
            }
            tracing::warn!(
                name: "schemreg.failover",
                endpoint = %endpoint,
                "registry endpoint unavailable, trying the next one"
            );
        }
    }

    /// Perform a single HTTP request attempt without retrying.
    async fn request_once(
        &self,
        method: &str,
        url: &str,
        extra_headers: &[(&str, &str)],
        body: Option<&[u8]>,
        auth_header: Option<&str>,
    ) -> Result<HttpResponse> {
        let method = reqwest::Method::from_bytes(method.as_bytes())
            .map_err(|_| SchemaRegError::config(format!("invalid HTTP method: {method}")))?;

        let mut builder = self.client.request(method, url);

        for (name, value) in extra_headers {
            builder = builder.header(*name, *value);
        }

        if let Some(b) = body {
            if b.len() > MAX_REQUEST_BODY_BYTES {
                return Err(SchemaRegError::config(format!(
                    "request body ({} bytes) exceeds the {MAX_REQUEST_BODY_BYTES}-byte limit",
                    b.len()
                )));
            }
            // `Bytes::copy_from_slice` costs the same single copy `to_vec`
            // would, but reqwest can then clone it per retry attempt for free.
            builder = builder.body(Bytes::copy_from_slice(b));
        }

        if let Some(provider) = &self.provider {
            builder = provider.authorize(builder).await?;
        } else if let Some(auth) = auth_header {
            let mut value = reqwest::header::HeaderValue::from_str(auth)
                .map_err(|_| SchemaRegError::config("invalid authorization header"))?;
            value.set_sensitive(true);
            builder = builder.header(reqwest::header::AUTHORIZATION, value);
        }
        let response = builder.send().await.map_err(classify_transport)?;

        let status = response.status().as_u16();
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|ct| ct.split(';').next())
            .map(|s| s.trim().to_string());

        // Parse `Retry-After` if present. Servers send this on 503 Service
        // Unavailable during rolling restarts just as often as on 429, so honour
        // it for every retryable status.
        let retry_after_ms = if is_retryable_status(status) {
            response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_retry_after_ms)
        } else {
            None
        };

        // Capture all response headers (lowercase names) for consumers like Apicurio
        // that return schema metadata in `X-Registry-*` headers.
        #[cfg(feature = "apicurio")]
        let headers: HashMap<String, String> = response
            .headers()
            .iter()
            .filter_map(|(name, value)| {
                value
                    .to_str()
                    .ok()
                    .map(|v| (name.as_str().to_lowercase(), v.to_string()))
            })
            .collect();

        // Reject oversized responses before buffering by checking Content-Length.
        if let Some(len) = response.content_length()
            && len as usize > MAX_BODY_BYTES
        {
            return Err(SchemaRegError::invalid_state(format!(
                "response Content-Length ({len} bytes) exceeds the {MAX_BODY_BYTES}-byte limit"
            )));
        }

        // Stream body chunks. We bail out as soon as we exceed MAX_BODY_BYTES
        // so we never buffer a full oversized response in memory.
        let mut buf = BytesMut::with_capacity(4096);
        let mut total = 0usize;
        let mut response = response;

        loop {
            let chunk = response.chunk().await.map_err(classify_transport)?;
            match chunk {
                Some(bytes) => {
                    total += bytes.len();
                    if total > MAX_BODY_BYTES {
                        return Err(SchemaRegError::invalid_state(format!(
                            "response body exceeds the {MAX_BODY_BYTES}-byte limit"
                        )));
                    }
                    buf.extend_from_slice(&bytes);
                }
                None => break,
            }
        }

        Ok(HttpResponse {
            status,
            content_type,
            body: buf.freeze(),
            retry_after_ms,
            #[cfg(feature = "apicurio")]
            headers,
        })
    }
}

// ── Shared URL / auth utilities used by confluent and apicurio modules ────────

/// Conservative percent-encoding set for URL path segments.
///
/// Encodes all characters that could break URL path parsing or be misinterpreted
/// by proxies and HTTP clients. Preserves RFC 3986 unreserved characters
/// (`A-Z a-z 0-9 - _ . ~`) and common sub-delimiters valid in path segments.
/// Deliberately encodes several characters that RFC 3986 technically permits
/// in path segments (e.g. `@`, `[`, `]`) to prevent any proxy or server from
/// normalising or reinterpreting them.
///
/// Note: `.` is intentionally NOT encoded so that dotted subjects like
/// `com.example.Order-value` round-trip without modification.  Bare `..` is
/// rejected by [`validate_subject`] before reaching this encoder.
pub(crate) static PATH_SEGMENT_ENCODE_SET: percent_encoding::AsciiSet = percent_encoding::CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'`')
    .add(b'{')
    .add(b'}')
    .add(b'/')
    .add(b'%')
    .add(b'[')
    .add(b']')
    .add(b'\\')
    .add(b'^')
    .add(b'@');

/// Percent-encode a path segment using RFC 3986 rules.
#[inline]
pub(crate) fn percent_encode(input: &str) -> String {
    percent_encoding::utf8_percent_encode(input, &PATH_SEGMENT_ENCODE_SET).to_string()
}

/// Normalise a registry base URL: lowercase the scheme, accept only `http`
/// and `https`, strip trailing slashes.
///
/// Every cleartext check runs on the result, so `HTTP://host` cannot slip past
/// a `starts_with("http://")`; reqwest would have sent it as plain HTTP.
pub(crate) fn normalize_url(url: String) -> crate::error::Result<String> {
    let url = url.trim();
    let Some((scheme, rest)) = url.split_once("://") else {
        return Err(crate::error::SchemaRegError::config(
            "schema registry URL needs a scheme: http:// or https://",
        ));
    };
    let scheme = scheme.to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        return Err(crate::error::SchemaRegError::config(format!(
            "schema registry URL scheme '{scheme}' is not supported; use https:// \
             (or http:// for a loopback development registry)"
        )));
    }
    Ok(format!("{scheme}://{}", rest.trim_end_matches('/')))
}

/// Validate the base URLs of a registry cluster and return them normalised.
///
/// The rules hold for every endpoint, because a failover may send credentials
/// to any of them: no userinfo in the URL, and no credentials over cleartext
/// HTTP except to a loopback address.
pub(crate) fn check_endpoints(
    urls: Vec<String>,
    has_credentials: bool,
) -> crate::error::Result<Vec<String>> {
    if urls.is_empty() {
        return Err(SchemaRegError::config("schema registry URL is required"));
    }
    urls.into_iter()
        .map(|url| {
            let url = normalize_url(url)?;
            reject_embedded_credentials(&url)?;
            if url.starts_with("http://") {
                if has_credentials && !is_loopback_host(&url) {
                    return Err(SchemaRegError::config(
                        "schema registry auth requires HTTPS — credentials would be sent in \
                         cleartext over HTTP. (Plain HTTP with credentials is permitted only \
                         for loopback hosts such as http://localhost:8081.)",
                    ));
                }
                tracing::warn!(
                    url = %url,
                    has_credentials,
                    "schema registry URL uses plain HTTP; use HTTPS in production"
                );
            }
            Ok(url)
        })
        .collect()
}

/// Split a comma-separated URL list, the form Confluent's `schema.registry.url`
/// takes, ignoring empty items.
pub(crate) fn split_urls(list: &str) -> Vec<String> {
    list.split(',')
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map(str::to_string)
        .collect()
}

/// Returns `true` when `url`'s host is a loopback address.
///
/// Used to decide whether cleartext HTTP may carry credentials. Traffic to
/// `localhost`, `127.0.0.0/8`, or `::1` never leaves the machine, so there is no
/// network on which to intercept it — the same "potentially trustworthy origin"
/// rule browsers apply to secure-context features.
///
/// Anything else — including a private-range address like `10.0.0.5`, which is
/// still a real network with real switches — is treated as untrusted.
pub(crate) fn is_loopback_host(url: &str) -> bool {
    let Some(scheme_end) = url.find("://") else {
        return false;
    };
    let authority = &url[scheme_end + 3..];
    let authority = &authority[..authority.find(['/', '?', '#']).unwrap_or(authority.len())];
    // Strip userinfo (already rejected elsewhere) and the port.
    let host = authority.rsplit('@').next().unwrap_or(authority);
    let host = if let Some(rest) = host.strip_prefix('[') {
        // IPv6 literal: [::1]:8081
        rest.split(']').next().unwrap_or(rest)
    } else {
        host.split(':').next().unwrap_or(host)
    };

    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    match host.parse::<std::net::IpAddr>() {
        Ok(ip) => ip.is_loopback(),
        Err(_) => false,
    }
}

/// Reject URLs that embed credentials in the authority component
/// (`user:pass@host`), preventing accidental clear-text credential exposure.
pub(crate) fn reject_embedded_credentials(url: &str) -> crate::error::Result<()> {
    let Some(scheme_end) = url.find("://") else {
        return Ok(());
    };
    let authority_start = scheme_end + 3;
    let authority = &url[authority_start..];
    let authority_end = authority.find(['/', '?', '#']).unwrap_or(authority.len());
    let authority_slice = &authority[..authority_end];
    if authority_slice.contains('@') {
        return Err(crate::error::SchemaRegError::config(
            "registry URL must not contain embedded credentials (user:pass@host); \
             use the builder's auth methods instead",
        ));
    }
    Ok(())
}

pub(crate) use crate::subject::validate_subject;

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn percent_encode_escapes_separators_and_traversal_helpers() {
        assert_eq!(percent_encode("a/b"), "a%2Fb");
        assert_eq!(percent_encode("a%2e%2e"), "a%252e%252e");
        assert_eq!(percent_encode("a b"), "a%20b");
        assert_eq!(percent_encode("a?b#c"), "a%3Fb%23c");
        // Unreserved characters and dots survive untouched.
        assert_eq!(
            percent_encode("com.example.Order-value"),
            "com.example.Order-value"
        );
    }

    #[test]
    fn reject_embedded_credentials_only_inspects_the_authority() {
        assert!(reject_embedded_credentials("https://user:pass@host").is_err());
        assert!(reject_embedded_credentials("https://host/path@notcreds").is_ok());
        assert!(reject_embedded_credentials("https://host?q=a@b").is_ok());
        assert!(reject_embedded_credentials("not-a-url").is_ok());
    }

    #[test]
    fn normalize_url_strips_only_trailing_slashes() {
        assert_eq!(
            normalize_url("https://h:8081///".into()).unwrap(),
            "https://h:8081"
        );
        assert_eq!(
            normalize_url("https://h:8081".into()).unwrap(),
            "https://h:8081"
        );
        assert_eq!(normalize_url("HTTP://Host/".into()).unwrap(), "http://Host");
        assert!(normalize_url("ftp://h".into()).is_err());
        assert!(normalize_url("h:8081".into()).is_err());
    }

    // ── Retry-After parsing (RFC 9110 §10.2.3) ────────────────────────────

    #[test]
    fn retry_after_delta_seconds() {
        assert_eq!(parse_retry_after_ms("120"), Some(120_000));
        assert_eq!(parse_retry_after_ms("0"), Some(0));
        assert_eq!(parse_retry_after_ms("  7  "), Some(7_000));
    }

    #[test]
    fn retry_after_delta_seconds_saturates() {
        assert_eq!(parse_retry_after_ms(&u64::MAX.to_string()), Some(u64::MAX));
    }

    #[test]
    fn retry_after_rejects_garbage() {
        for bad in ["", "soon", "-5", "1.5", "12x", "Wed, 21 Oct 2015"] {
            assert_eq!(parse_retry_after_ms(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn http_date_epoch_and_known_timestamps() {
        // The canonical RFC example.
        assert_eq!(
            parse_http_date_unix_secs("Sun, 06 Nov 1994 08:49:37 GMT"),
            Some(784_111_777)
        );
        // Unix epoch itself.
        assert_eq!(
            parse_http_date_unix_secs("Thu, 01 Jan 1970 00:00:00 GMT"),
            Some(0)
        );
        // A date the RFC 9110 text uses.
        assert_eq!(
            parse_http_date_unix_secs("Wed, 21 Oct 2015 07:28:00 GMT"),
            Some(1_445_412_480)
        );
        // 2038 — past the 32-bit rollover.
        assert_eq!(
            parse_http_date_unix_secs("Tue, 19 Jan 2038 03:14:08 GMT"),
            Some(2_147_483_648)
        );
    }

    #[test]
    fn http_date_handles_leap_years_and_century_rules() {
        // 2000 is a leap year (divisible by 400).
        assert_eq!(
            parse_http_date_unix_secs("Tue, 29 Feb 2000 00:00:00 GMT"),
            Some(951_782_400)
        );
        // 2024 is a leap year (divisible by 4).
        assert_eq!(
            parse_http_date_unix_secs("Thu, 29 Feb 2024 00:00:00 GMT"),
            Some(1_709_164_800)
        );
        // 1 Mar 1900 — 1900 is NOT a leap year (divisible by 100, not 400).
        // If the 100-year rule were missing this would be off by 86 400.
        assert_eq!(
            parse_http_date_unix_secs("Thu, 01 Mar 1900 00:00:00 GMT"),
            Some(-2_203_891_200)
        );
    }

    #[test]
    fn http_date_accepts_leap_seconds() {
        assert!(parse_http_date_unix_secs("Sat, 31 Dec 2016 23:59:60 GMT").is_some());
    }

    #[test]
    fn http_date_rejects_malformed_input() {
        for bad in [
            "Sun, 06 Nov 1994 08:49:37",      // no GMT
            "Sun 06 Nov 1994 08:49:37 GMT",   // no comma
            "Sun, 06 Xxx 1994 08:49:37 GMT",  // bad month
            "Sun, 06 Nov 1994 24:49:37 GMT",  // hour out of range
            "Sun, 06 Nov 1994 08:60:37 GMT",  // minute out of range
            "Sun, 32 Nov 1994 08:49:37 GMT",  // day out of range
            "Sun, 00 Nov 1994 08:49:37 GMT",  // day zero
            "Sunday, 06-Nov-94 08:49:37 GMT", // obsolete RFC 850 form
            "Sun Nov  6 08:49:37 1994",       // obsolete asctime form
        ] {
            assert_eq!(parse_http_date_unix_secs(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn http_date_in_the_past_means_retry_now() {
        assert_eq!(
            parse_retry_after_ms("Sun, 06 Nov 1994 08:49:37 GMT"),
            Some(0),
            "a past date is clock skew, not a parse failure"
        );
    }

    #[test]
    fn http_date_in_the_future_yields_a_positive_delay() {
        let Some(ms) = parse_retry_after_ms("Tue, 19 Jan 2038 03:14:08 GMT") else {
            unreachable!("a well-formed future date must parse")
        };
        assert!(ms > 0, "a future date must produce a positive delay");
    }

    #[test]
    fn days_from_civil_matches_known_anchors() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(1969, 12, 31), -1);
        assert_eq!(days_from_civil(2000, 3, 1), 11_017);
        assert_eq!(days_from_civil(2024, 1, 1), 19_723);
    }

    #[test]
    fn loopback_hosts_are_recognised() {
        for url in [
            "http://localhost:8081",
            "http://LOCALHOST/path",
            "http://127.0.0.1:8081",
            "http://127.1.2.3",
            "http://[::1]:8081",
            "https://localhost",
        ] {
            assert!(is_loopback_host(url), "{url} must be loopback");
        }
    }

    #[test]
    fn non_loopback_hosts_are_rejected() {
        for url in [
            "http://registry.example.com",
            // A private range is still a real network with real switches.
            "http://10.0.0.5:8081",
            "http://192.168.1.10",
            "http://[2001:db8::1]:8081",
            // Homograph attempts must not be mistaken for localhost.
            "http://localhost.evil.com",
            "http://notlocalhost",
            "not-a-url",
        ] {
            assert!(!is_loopback_host(url), "{url} must NOT be loopback");
        }
    }

    #[test]
    fn retryable_status_matches_the_documented_policy() {
        assert!(is_retryable_status(429));
        assert!(is_retryable_status(500));
        assert!(is_retryable_status(503));
        assert!(!is_retryable_status(400));
        assert!(!is_retryable_status(404));
        assert!(!is_retryable_status(200));
    }
}
