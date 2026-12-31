//! Cache statistics — a cheap, allocation-free snapshot of what every bounded
//! cache in the crate has been doing.
//!
//! Every cache — the registry caches, each encoder's subject cache and each
//! decoder's parsed-schema cache — exposes `stats()`. Poll it into whatever
//! metrics library you use; the crate itself depends on none. Spans for the
//! slow paths (`schemreg.cache.fill`, `schemreg.registry.request`,
//! `schemreg.prepare`) go through `tracing`; the warm path emits nothing.

use std::sync::atomic::{AtomicU64, Ordering};

/// A point-in-time snapshot of one cache's counters.
///
/// Counters are monotonic since the cache was created; read two snapshots and
/// subtract for a rate. Fields are read one at a time, so a snapshot taken
/// under load is not atomic across fields.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CacheStats {
    /// Lookups answered from the cache.
    pub hits: u64,
    /// Lookups that started a fill — one backend round-trip each.
    pub misses: u64,
    /// Lookups that joined another caller's in-flight fill instead of
    /// issuing their own.
    pub coalesced: u64,
    /// Entries dropped because the cache was full. Steady growth means the
    /// capacity is below the working set.
    pub evictions: u64,
    /// Entries removed by `invalidate`, `invalidate_subject` or `clear`.
    pub invalidations: u64,
    /// Synchronous `try_*` calls that found nothing cached and answered
    /// `NotCached`.
    pub sync_misses: u64,
    /// Fills that failed or were cancelled. Errors are never cached.
    pub fill_errors: u64,
    /// Entries cached now.
    pub entries: usize,
    /// The configured bound.
    pub capacity: usize,
}

impl CacheStats {
    /// `hits / (hits + misses + coalesced)`, or `None` before the first
    /// lookup.
    #[must_use]
    pub fn hit_ratio(&self) -> Option<f64> {
        let total = self.hits + self.misses + self.coalesced;
        // Precision loss only beyond 2^53 lookups.
        #[allow(clippy::cast_precision_loss)]
        (total > 0).then_some(self.hits as f64 / total as f64)
    }
}

/// The live counters behind a [`CacheStats`]. Relaxed atomics: one
/// uncontended `fetch_add` per event, no ordering with the data itself.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    hits: AtomicU64,
    misses: AtomicU64,
    coalesced: AtomicU64,
    evictions: AtomicU64,
    invalidations: AtomicU64,
    sync_misses: AtomicU64,
    fill_errors: AtomicU64,
}

macro_rules! bump {
    ($($fn:ident => $field:ident),* $(,)?) => {
        impl Counters {
            $(
                #[inline]
                pub(crate) fn $fn(&self) {
                    self.$field.fetch_add(1, Ordering::Relaxed);
                }
            )*
        }
    };
}

bump!(
    hit => hits,
    miss => misses,
    coalesced => coalesced,
    evicted => evictions,
    sync_miss => sync_misses,
    fill_error => fill_errors,
);

impl Counters {
    pub(crate) fn invalidated(&self, n: usize) {
        if n > 0 {
            self.invalidations
                .fetch_add(u64::try_from(n).unwrap_or(u64::MAX), Ordering::Relaxed);
        }
    }

    pub(crate) fn snapshot(&self, entries: usize, capacity: usize) -> CacheStats {
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        CacheStats {
            hits: get(&self.hits),
            misses: get(&self.misses),
            coalesced: get(&self.coalesced),
            evictions: get(&self.evictions),
            invalidations: get(&self.invalidations),
            sync_misses: get(&self.sync_misses),
            fill_errors: get(&self.fill_errors),
            entries,
            capacity,
        }
    }
}

/// The `schemreg.outcome` span field: `ok`, `retryable_error` or
/// `permanent_error`.
pub(crate) fn outcome<T>(result: &crate::error::Result<T>) -> &'static str {
    match result {
        Ok(_) => "ok",
        Err(e) if e.is_retryable() => "retryable_error",
        Err(_) => "permanent_error",
    }
}
