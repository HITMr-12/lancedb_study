// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::ops::Range;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result as OSResult,
};
use tracing::{debug, warn};

use super::l1_cache::L1Cache;
use super::l2_cache::L2Cache;
use super::metrics::CacheMetrics;
use super::path_policy::{CacheDecision, PathPolicy};
use super::singleflight::SingleFlight;
use super::RangeCacheConfig;

/// Maximum number of entries in the promotion tracker before cleanup is forced.
const PROMOTION_TRACKER_MAX_ENTRIES: usize = 10000;

/// Track when an L1 entry was first inserted, for L2 promotion decisions.
struct PromotionTracker {
    inserted_at: Instant,
    /// Has this entry been accessed a second time within the promotion window?
    re_accessed: bool,
}

/// An [`ObjectStore`] decorator that caches range reads.
///
/// Only `get_range` and `get_ranges` are intercepted; all other operations
/// are delegated to the inner store.
pub struct RangeCacheStore {
    inner: Arc<dyn ObjectStore>,
    l1: Arc<L1Cache>,
    l2: Arc<L2Cache>,
    sf: Arc<SingleFlight>,
    metrics: Arc<CacheMetrics>,
    config: RangeCacheConfig,
    /// Tracks insert times for L2 promotion window decisions.
    /// Bounded to ~10K entries; stale entries are cleaned on access and
    /// when the capacity threshold is exceeded.
    promotion_tracker: tokio::sync::Mutex<HashMap<String, PromotionTracker>>,
    /// Store identity prefix for cache key construction.
    store_prefix: String,
}

impl Debug for RangeCacheStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeCacheStore")
            .field("inner", &self.inner)
            .field("config", &self.config)
            .finish()
    }
}

impl std::fmt::Display for RangeCacheStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "RangeCacheStore(l1={}, l2={})",
            if self.l1.is_enabled() { "enabled" } else { "disabled" },
            if self.l2.is_enabled() { "enabled" } else { "disabled" },
        )
    }
}

impl RangeCacheStore {
    /// Create a new RangeCacheStore.
    ///
    /// `store_prefix` is the identity of the wrapped store (e.g. "s3://bucket-name").
    /// It is used in cache keys to prevent cross-bucket false hits.
    ///
    /// If L2 initialization fails (permission denied, disk full, etc.), L2 is
    /// gracefully degraded to disabled rather than panicking.
    pub fn new(
        inner: Arc<dyn ObjectStore>,
        config: RangeCacheConfig,
        store_prefix: String,
    ) -> Self {
        let l1 = Arc::new(L1Cache::new(&config));

        let l2 = match L2Cache::new(&config) {
            Ok(l2) => Arc::new(l2),
            Err(e) => {
                warn!("Failed to initialize L2 cache (disabled): {}", e);
                Arc::new(L2Cache::disabled())
            }
        };

        Self {
            inner,
            l1,
            l2,
            sf: Arc::new(SingleFlight::new()),
            metrics: Arc::new(CacheMetrics::new()),
            config,
            promotion_tracker: tokio::sync::Mutex::new(HashMap::new()),
            store_prefix,
        }
    }

    /// Return a read-only snapshot of cache statistics.
    pub fn stats(&self) -> super::metrics::CacheStats {
        self.metrics.snapshot(
            self.l1.entry_count(),
            self.l1.weighted_size(),
            self.l2.total_bytes(),
        )
    }

    /// Clear all cached entries (L1 + L2).
    pub async fn clear(&self) {
        self.l1.clear().await;
        // L2 cleanup deferred to Drop or explicit shutdown
    }

    /// Build a full cache key including store identity.
    /// Format: "{store_prefix}:{path}:{offset}"
    fn full_key(&self, path: &Path, offset: u64) -> String {
        format!("{}:{}:{}", self.store_prefix, path.as_ref(), offset)
    }

    /// Check if a key already exists in L2 (avoids redundant promotion writes).
    async fn l2_contains(&self, key: &str) -> bool {
        self.l2.contains(key).await
    }

    /// Handle L2 promotion check.
    ///
    /// After L1 insert, track this entry. If it is accessed again within
    /// `l2_promotion_delay`, it is eligible for L2 promotion.
    ///
    /// Skips promotion if the key already exists in L2.
    async fn maybe_promote_to_l2(&self, key: &str, data: &Bytes, is_reaccess: bool) {
        if !self.l2.is_enabled() {
            return;
        }
        if data.len() < self.config.l2_min_entry_bytes {
            return;
        }

        // Skip if already in L2
        if self.l2_contains(key).await {
            // Clean up stale tracker
            let mut tracker = self.promotion_tracker.lock().await;
            tracker.remove(key);
            return;
        }

        if is_reaccess {
            // Second access within the window → promote to L2 asynchronously
            let l2 = self.l2.clone();
            let key = key.to_string();
            let data = data.clone();
            tokio::spawn(async move {
                if let Err(e) = l2.put(&key, &data).await {
                    debug!("L2 promotion failed for key={}: {}", key, e);
                }
            });
        } else {
            // First access → record timestamp for future promotion decision
            let mut tracker = self.promotion_tracker.lock().await;
            tracker.insert(
                key.to_string(),
                PromotionTracker {
                    inserted_at: Instant::now(),
                    re_accessed: false,
                },
            );
        }
    }

    /// Check if a key is within the L2 promotion window.
    ///
    /// Returns true if the key should be promoted to L2 (second access within
    /// the window). The tracker entry is removed after returning true.
    ///
    /// Also performs bounded cleanup: if the tracker exceeds
    /// `PROMOTION_TRACKER_MAX_ENTRIES`, expired entries are purged.
    async fn check_promotion_window(&self, key: &str) -> bool {
        let mut tracker = self.promotion_tracker.lock().await;

        // Bounded cleanup: if too many entries, purge expired ones
        if tracker.len() > PROMOTION_TRACKER_MAX_ENTRIES {
            let delay = self.config.l2_promotion_delay;
            tracker.retain(|_, v| v.inserted_at.elapsed() <= delay);
        }

        if let Some(entry) = tracker.get_mut(key) {
            if entry.re_accessed {
                // Already marked — remove tracker to prevent redundant promotions
                tracker.remove(key);
                return true;
            }
            if entry.inserted_at.elapsed() <= self.config.l2_promotion_delay {
                // Within window on second access → promote
                tracker.remove(key);
                return true;
            }
            // Window expired — remove tracker
            tracker.remove(key);
        }
        false
    }

    // -------------------------------------------------------------------
    // Core read path: get_range
    // -------------------------------------------------------------------

    /// Every data-page read from Lance passes through this method.
    ///
    /// Flow:
    ///   1. Path policy + disabled L1 → fast bypass.
    ///   2. L1 exact match — O(1) hash lookup (strict offset matching).
    ///   3. L2 lookup — disk read with xxHash64 checksum verification.
    ///   4. Singleflight remote fetch — merged for concurrent same-key calls.
    async fn get_range_internal(
        &self,
        location: &Path,
        range: Range<u64>,
    ) -> OSResult<Bytes> {
        // Step 1: Path policy + disabled L1 → fast bypass
        let policy = PathPolicy::classify(location);
        if !self.l1.is_enabled() || policy == CacheDecision::Bypass
        {
            self.metrics.bypass_count.fetch_add(1, Ordering::Relaxed);
            return self.inner.get_range(location, range).await;
        }

        let q_start = range.start;
        let q_end = range.end;
        let req_len = q_end - q_start;
        let cache_key = self.full_key(location, q_start);

        // Step 2: L1 exact match (strict offset matching)
        if let Some(data) = self.l1.get_exact(&cache_key, req_len).await {
            self.metrics.l1_hits.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .cache_served_bytes
                .fetch_add(req_len, Ordering::Relaxed);

            // Check L2 promotion window
            let promote = self.check_promotion_window(&cache_key).await;
            if promote {
                self.maybe_promote_to_l2(&cache_key, &data, true).await;
            }

            return Ok(data);
        }

        // Step 3: L2 lookup
        if self.l2.is_enabled() {
            match self.l2.get(&cache_key).await {
                Ok(Some(data)) => {
                    self.metrics.l2_hits.fetch_add(1, Ordering::Relaxed);
                    self.metrics
                        .cache_served_bytes
                        .fetch_add(data.len() as u64, Ordering::Relaxed);

                    // Promote L2 data to L1
                    if data.len() as u64 >= req_len {
                        let result = data.slice(..req_len as usize);
                        self.l1.insert(&cache_key, data.clone()).await;
                        return Ok(result);
                    }
                    // data shorter than request — fall through to remote
                }
                Ok(None) => {
                    self.metrics.l2_misses.fetch_add(1, Ordering::Relaxed);
                }
                Err(e) => {
                    self.metrics.l2_misses.fetch_add(1, Ordering::Relaxed);
                    debug!("L2 read error for key={}: {}", cache_key, e);
                }
            }
        }

        // Step 4: Singleflight remote fetch
        self.metrics.l1_misses.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .remote_requests
            .fetch_add(1, Ordering::Relaxed);

        let inner = self.inner.clone();
        let location = location.clone();
        let range = range.clone();
        let sf_key = self.full_key(&location, q_start);

        let data = self
            .sf
            .do_or_join(sf_key.clone(), move || {
                let inner = inner.clone();
                let location = location.clone();
                let range = range.clone();
                async move { inner.get_range(&location, range).await }
            })
            .await?;

        // Cache the result in L1
        self.l1.insert(&sf_key, data.clone()).await;

        // Track for L2 promotion (first access)
        self.maybe_promote_to_l2(&sf_key, &data, false).await;

        self.metrics
            .remote_requests_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);

        Ok(data)
    }

    // -------------------------------------------------------------------
    // Core read path: get_ranges
    // -------------------------------------------------------------------

    /// Lance's I/O scheduler may batch multiple adjacent page reads into a
    /// single `get_ranges()` call. Each range is independently checked against
    /// L1 → L2 cache. Misses are batched into one remote call.
    ///
    /// NOTE (v1): miss ranges are fetched via a single bulk `inner.get_ranges()`
    /// without per-range singleflight. If multiple concurrent `get_ranges` calls
    /// have overlapping miss ranges, redundant remote I/O may occur. This can
    /// be addressed in a future version.
    async fn get_ranges_internal(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> OSResult<Vec<Bytes>> {
        // Bypass path or L1 disabled → delegate directly
        let policy = PathPolicy::classify(location);
        if !self.l1.is_enabled() || policy == CacheDecision::Bypass
        {
            self.metrics
                .bypass_count
                .fetch_add(ranges.len() as u64, Ordering::Relaxed);
            return self.inner.get_ranges(location, ranges).await;
        }

        let mut results: Vec<Option<Bytes>> = vec![None; ranges.len()];
        let mut miss_indices: Vec<usize> = Vec::new();
        let mut miss_ranges: Vec<Range<u64>> = Vec::new();

        // Phase 1: Check L1 → L2 for each range
        for (i, range) in ranges.iter().enumerate() {
            let q_start = range.start;
            let q_end = range.end;
            let req_len = q_end - q_start;
            let cache_key = self.full_key(location, q_start);

            // L1 exact match
            if let Some(data) = self.l1.get_exact(&cache_key, req_len).await {
                self.metrics.l1_hits.fetch_add(1, Ordering::Relaxed);
                self.metrics
                    .cache_served_bytes
                    .fetch_add(req_len, Ordering::Relaxed);

                let promote = self.check_promotion_window(&cache_key).await;
                if promote {
                    self.maybe_promote_to_l2(&cache_key, &data, true).await;
                }

                results[i] = Some(data);
                continue;
            }

            // L2 lookup
            let mut l2_hit = false;
            if self.l2.is_enabled() {
                match self.l2.get(&cache_key).await {
                    Ok(Some(data)) => {
                        self.metrics.l2_hits.fetch_add(1, Ordering::Relaxed);
                        self.metrics
                            .cache_served_bytes
                            .fetch_add(data.len() as u64, Ordering::Relaxed);

                        if data.len() as u64 >= req_len {
                            let result = data.slice(..req_len as usize);
                            self.l1.insert(&cache_key, data.clone()).await;
                            results[i] = Some(result);
                            l2_hit = true;
                        }
                    }
                    Ok(None) => {
                        self.metrics.l2_misses.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => {
                        self.metrics.l2_misses.fetch_add(1, Ordering::Relaxed);
                        debug!("L2 read error for key={}: {}", cache_key, e);
                    }
                }
            }

            if l2_hit {
                continue;
            }

            // Miss — collect for batch fetch
            miss_indices.push(i);
            miss_ranges.push(range.clone());
        }

        // Phase 2: Batch fetch misses from remote
        if !miss_ranges.is_empty() {
            self.metrics
                .remote_requests
                .fetch_add(1, Ordering::Relaxed);
            self.metrics
                .l1_misses
                .fetch_add(miss_ranges.len() as u64, Ordering::Relaxed);

            let remote_data = self.inner.get_ranges(location, &miss_ranges).await?;

            // Phase 3: Fill results and cache
            for (idx, data) in miss_indices.iter().zip(remote_data.into_iter()) {
                let range = &ranges[*idx];
                let sf_key = self.full_key(location, range.start);

                self.l1.insert(&sf_key, data.clone()).await;

                self.maybe_promote_to_l2(&sf_key, &data, false).await;

                self.metrics
                    .remote_requests_bytes
                    .fetch_add(data.len() as u64, Ordering::Relaxed);
                results[*idx] = Some(data);
            }
        }

        // Unwrap all results
        results
            .into_iter()
            .map(|r| {
                r.ok_or_else(|| object_store::Error::Generic {
                    store: "RangeCacheStore",
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        "internal error: missing result after fetch",
                    )),
                })
            })
            .collect()
    }

    /// Intercepted convenience method for single range reads.
    ///
    /// `ObjectStoreExt::get_range` delegates to `get_opts` which is a pure
    /// passthrough — this inherent method goes through the cache instead.
    /// Callers who hold a concrete `RangeCacheStore` (e.g. tests) should
    /// use this; callers using `Arc<dyn ObjectStore>` will get the
    /// `ObjectStoreExt` implementation which goes through `get_opts`.
    pub async fn get_range(
        &self,
        location: &Path,
        range: Range<u64>,
    ) -> OSResult<Bytes> {
        self.get_range_internal(location, range).await
    }

    /// Intercepted convenience method for batched range reads.
    pub async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> OSResult<Vec<Bytes>> {
        self.get_ranges_internal(location, ranges).await
    }

    #[cfg(test)]
    pub(crate) fn inner_store(&self) -> &Arc<dyn ObjectStore> {
        &self.inner
    }
}

// -----------------------------------------------------------------------
// ObjectStore trait implementation
// -----------------------------------------------------------------------

#[async_trait]
impl ObjectStore for RangeCacheStore {
    // --- Intercepted read operations ---

    /// Override `get_ranges` to intercept and cache range reads.
    /// `get_range` is an `ObjectStoreExt` convenience method whose default
    /// impl delegates to `get_opts`; Lance's I/O primarily uses `get_ranges`,
    /// which we capture here.
    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> OSResult<Vec<Bytes>> {
        self.get_ranges_internal(location, ranges).await
    }

    // --- Delegated operations (passthrough) ---

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> OSResult<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> OSResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> OSResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, OSResult<Path>>,
    ) -> BoxStream<'static, OSResult<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, OSResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, OSResult<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> OSResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> OSResult<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> OSResult<()> {
        self.inner.rename_opts(from, to, options).await
    }
}
