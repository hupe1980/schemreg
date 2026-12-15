//! Renewable REST credentials. The application owns the identity exchange.
use crate::cache_inner::InMemoryCache;
use crate::{Result, SchemaRegError};
use reqwest::header::{AUTHORIZATION, HeaderValue};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, timeout};
use zeroize::Zeroizing;

/// An opaque bearer credential with a remaining lifetime.
///
/// Construct one inside a [`TokenProvider`] callback. Supply the raw token
/// without the Bearer prefix and subtract any time already spent acquiring it.
pub struct AccessToken {
    value: Zeroizing<String>,
    refresh: Instant,
    expires: Instant,
}

impl AccessToken {
    /// Reject empty, expired or malformed credentials without echoing them.
    pub fn new(value: impl Into<String>, lifetime: Duration) -> Result<Self> {
        let value = Zeroizing::new(value.into());
        if lifetime.is_zero() || value.is_empty() || !value.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(SchemaRegError::TokenUnavailable);
        }
        let expires = Instant::now()
            .checked_add(lifetime)
            .ok_or(SchemaRegError::TokenUnavailable)?;
        Ok(Self {
            value,
            expires,
            refresh: expires - (lifetime / 2).min(Duration::from_secs(30)),
        })
    }
}

type Fetch =
    Box<dyn Fn() -> futures::future::BoxFuture<'static, Result<AccessToken>> + Send + Sync>;

/// A client-local, asynchronous bearer token source for either REST backend.
///
/// Refresh runs on demand, at most 30 seconds before expiry or halfway through
/// a short lease. Concurrent requests share one refresh. No task runs in the
/// background. Providers require HTTPS and turn off redirect following.
///
/// ```no_run
/// # use schemreg::{TokenProvider,AccessToken};
/// use std::time::Duration;
/// # async fn issue() -> schemreg::Result<String> { unimplemented!() }
/// let provider = TokenProvider::new(|| async {
///     AccessToken::new(issue().await?, Duration::from_secs(300))
/// });
/// ```
pub struct TokenProvider {
    fetch: Fetch,
    cache: InMemoryCache<(), AccessToken>,
    timeout: Duration,
    cluster: Option<String>,
    pool: Option<String>,
}

impl TokenProvider {
    /// Use a callback returning a fresh lease. Provider error details are redacted.
    pub fn new<F, Fut>(fetch: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<AccessToken>> + Send + 'static,
    {
        Self {
            fetch: Box::new(move || Box::pin(fetch())),
            cache: InMemoryCache::new(Some(1), |_| SchemaRegError::TokenUnavailable),
            timeout: Duration::from_secs(10),
            cluster: None,
            pool: None,
        }
    }

    /// Bound a refresh attempt (default 10 seconds).
    #[must_use]
    pub fn refresh_timeout(mut self, duration: Duration) -> Self {
        self.timeout = duration;
        self
    }

    /// Attach the Confluent Cloud logical Schema Registry cluster ID.
    #[must_use]
    pub fn logical_cluster(mut self, id: impl Into<String>) -> Self {
        self.cluster = Some(id.into());
        self
    }

    /// Attach the Confluent Cloud identity pool ID.
    #[must_use]
    pub fn identity_pool(mut self, id: impl Into<String>) -> Self {
        self.pool = Some(id.into());
        self
    }

    pub(crate) fn validate(&self, url: &str, has_static_auth: bool) -> Result<()> {
        if has_static_auth || !url.starts_with("https://") {
            return Err(SchemaRegError::config(
                "a token provider requires HTTPS and cannot be combined with static authentication",
            ));
        }
        if self.timeout.is_zero() || Instant::now().checked_add(self.timeout).is_none() {
            return Err(SchemaRegError::config("invalid token refresh timeout"));
        }
        for id in [&self.cluster, &self.pool].into_iter().flatten() {
            if id.is_empty()
                || id.len() > 256
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            {
                return Err(SchemaRegError::config(
                    "invalid registry routing identifier",
                ));
            }
        }
        Ok(())
    }

    async fn lease(&self) -> Result<Arc<AccessToken>> {
        if let Some(token) = self.cache.get(&()) {
            if Instant::now() < token.refresh {
                return Ok(token);
            }
            // Remove only the observed lease. A concurrent refresh may have won.
            self.cache
                .invalidate_matching(|current| std::ptr::eq(current, token.as_ref()));
        }
        let token = self
            .cache
            .get_or_fetch((), || async {
                let token = timeout(self.timeout, (self.fetch)())
                    .await
                    .map_err(|_| SchemaRegError::TokenTimeout)?
                    .map_err(|_| SchemaRegError::TokenUnavailable)?;
                if token.expires <= Instant::now() {
                    return Err(SchemaRegError::TokenUnavailable);
                }
                Ok(Arc::new(token))
            })
            .await?;
        if token.expires <= Instant::now() {
            return Err(SchemaRegError::TokenUnavailable);
        }
        Ok(token)
    }

    pub(crate) async fn authorize(
        &self,
        mut req: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder> {
        let token = self.lease().await?;
        let raw = Zeroizing::new(format!("Bearer {}", token.value.as_str()));
        let mut header =
            HeaderValue::from_str(&raw).map_err(|_| SchemaRegError::TokenUnavailable)?;
        header.set_sensitive(true);
        req = req.header(AUTHORIZATION, header);
        if let Some(cluster) = &self.cluster {
            req = req.header("target-sr-cluster", cluster);
        }
        if let Some(pool) = &self.pool {
            req = req.header("confluent-identity-pool-id", pool);
        }
        Ok(req)
    }
}

impl std::fmt::Debug for AccessToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AccessToken(***)")
    }
}
impl std::fmt::Debug for TokenProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenProvider")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn rotation_coalesces_and_redacts() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let provider = TokenProvider::new(move || {
            let call = counter.fetch_add(1, Ordering::SeqCst);
            async move {
                tokio::task::yield_now().await;
                let mut token =
                    AccessToken::new(format!("private-{call}"), Duration::from_secs(60))?;
                if call == 0 {
                    token.refresh = Instant::now();
                }
                Ok(token)
            }
        });
        let initial = provider.lease().await.unwrap();
        assert!(!format!("{initial:?}").contains("private"));
        let cohort = futures::future::join_all((0..16).map(|_| provider.lease())).await;
        for result in cohort {
            assert_eq!(result.unwrap().value.as_str(), "private-1");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cancelled_refresh_wakes_waiters_and_recovers() {
        let calls = AtomicUsize::new(0);
        let provider = TokenProvider::new(move || {
            let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
            async move {
                if first {
                    std::future::pending::<()>().await;
                }
                AccessToken::new("fresh", Duration::from_secs(60))
            }
        });
        let mut leader = Box::pin(provider.lease());
        let mut waiter = Box::pin(provider.lease());
        assert!(futures::poll!(&mut leader).is_pending());
        assert!(futures::poll!(&mut waiter).is_pending());
        drop(leader);
        assert!(waiter.await.unwrap_err().is_auth_error());
        assert!(provider.lease().await.is_ok());
    }

    #[tokio::test]
    async fn expired_failed_or_stalled_provider_never_supplies_a_header() {
        let provider = TokenProvider::new(|| async {
            let mut token = AccessToken::new("expired", Duration::from_secs(1))?;
            token.expires = Instant::now();
            Ok(token)
        });
        assert!(provider.lease().await.unwrap_err().is_auth_error());
        let provider =
            TokenProvider::new(|| async { Err(SchemaRegError::config("private-marker")) });
        let err = provider.lease().await.unwrap_err();
        assert!(!err.is_retryable() && err.status().is_none());
        assert!(!format!("{err:?}").contains("private-marker"));
        let provider =
            TokenProvider::new(std::future::pending).refresh_timeout(Duration::from_millis(1));
        assert!(matches!(
            provider.lease().await,
            Err(SchemaRegError::TokenTimeout)
        ));
    }
}
