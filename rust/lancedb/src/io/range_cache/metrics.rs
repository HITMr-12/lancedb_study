// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::atomic::{AtomicU64, Ordering};

/// Complete cache metrics collected at runtime.
pub struct CacheMetrics {
    // --- Request counters ---
    pub l1_hits: AtomicU64,
    pub l1_misses: AtomicU64,
    pub l2_hits: AtomicU64,
    pub l2_misses: AtomicU64,
    pub bypass_count: AtomicU64,
    pub remote_requests: AtomicU64,
    pub remote_requests_bytes: AtomicU64,
    pub cache_served_bytes: AtomicU64,

    // --- Singleflight ---
    pub singleflight_merged: AtomicU64,

    // --- L2 eviction ---
    pub l2_evictions_capacity: AtomicU64,
    pub l2_evictions_corrupt: AtomicU64,
}

impl CacheMetrics {
    pub fn new() -> Self {
        Self {
            l1_hits: AtomicU64::new(0),
            l1_misses: AtomicU64::new(0),
            l2_hits: AtomicU64::new(0),
            l2_misses: AtomicU64::new(0),
            bypass_count: AtomicU64::new(0),
            remote_requests: AtomicU64::new(0),
            remote_requests_bytes: AtomicU64::new(0),
            cache_served_bytes: AtomicU64::new(0),
            singleflight_merged: AtomicU64::new(0),
            l2_evictions_capacity: AtomicU64::new(0),
            l2_evictions_corrupt: AtomicU64::new(0),
        }
    }
}

/// Read-only snapshot of cache statistics, returned by `RangeCacheStore::stats()`.
#[derive(Clone, Debug, Default)]
pub struct CacheStats {
    /// Overall hit rate [0.0, 1.0] for cacheable paths.
    pub hit_rate: f64,
    /// Total L1 hits.
    pub l1_hits: u64,
    /// Total L1 misses.
    pub l1_misses: u64,
    /// Total L2 hits.
    pub l2_hits: u64,
    /// Total L2 misses.
    pub l2_misses: u64,
    /// Number of requests that bypassed the cache (non-cacheable paths).
    pub bypass_count: u64,
    /// Number of remote fetch requests issued.
    pub remote_requests: u64,
    /// Total bytes served from L1 or L2.
    pub cache_served_bytes: u64,
    /// Total bytes fetched from remote.
    pub remote_bytes: u64,
    /// Number of concurrent requests merged by singleflight.
    pub singleflight_merged: u64,
    /// Current L1 entry count.
    pub l1_entry_count: u64,
    /// Approximate L1 total bytes.
    pub l1_size_bytes: u64,
    /// Current L2 total bytes.
    pub l2_size_bytes: u64,
    /// L2 evictions due to capacity.
    pub l2_evictions_capacity: u64,
    /// L2 evictions due to corruption.
    pub l2_evictions_corrupt: u64,
}

impl CacheMetrics {
    /// Build a snapshot from the current atomic counters.
    pub fn snapshot(
        &self,
        l1_entry_count: u64,
        l1_size_bytes: u64,
        l2_size_bytes: u64,
    ) -> CacheStats {
        let l1_hits = self.l1_hits.load(Ordering::Relaxed);
        let l1_misses = self.l1_misses.load(Ordering::Relaxed);
        let l2_hits = self.l2_hits.load(Ordering::Relaxed);
        let total_hits = l1_hits + l2_hits;
        let total_misses = l1_misses;
        let total = total_hits + total_misses;
        let hit_rate = if total == 0 {
            0.0
        } else {
            total_hits as f64 / total as f64
        };

        CacheStats {
            hit_rate,
            l1_hits,
            l1_misses,
            l2_hits,
            l2_misses: self.l2_misses.load(Ordering::Relaxed),
            bypass_count: self.bypass_count.load(Ordering::Relaxed),
            remote_requests: self.remote_requests.load(Ordering::Relaxed),
            cache_served_bytes: self.cache_served_bytes.load(Ordering::Relaxed),
            remote_bytes: self.remote_requests_bytes.load(Ordering::Relaxed),
            singleflight_merged: self.singleflight_merged.load(Ordering::Relaxed),
            l1_entry_count,
            l1_size_bytes,
            l2_size_bytes,
            l2_evictions_capacity: self.l2_evictions_capacity.load(Ordering::Relaxed),
            l2_evictions_corrupt: self.l2_evictions_corrupt.load(Ordering::Relaxed),
        }
    }

    /// Record a singleflight merge: N waiters were merged into one fetch.
    /// `merged_count` = N - 1 (the first caller is not "merged").
    pub fn record_singleflight_merged(&self, merged_count: u64) {
        if merged_count > 0 {
            self.singleflight_merged
                .fetch_add(merged_count, Ordering::Relaxed);
        }
    }

    /// Record an L2 eviction.
    pub fn record_l2_eviction(&self, reason: L2EvictionReason) {
        match reason {
            L2EvictionReason::Capacity => {
                self.l2_evictions_capacity
                    .fetch_add(1, Ordering::Relaxed);
            }
            L2EvictionReason::Corrupt => {
                self.l2_evictions_corrupt
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

pub enum L2EvictionReason {
    Capacity,
    Corrupt,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hit_rate_calculation() {
        let metrics = CacheMetrics::new();
        for _ in 0..10 {
            metrics.l1_hits.fetch_add(1, Ordering::Relaxed);
            metrics.l1_misses.fetch_add(1, Ordering::Relaxed);
        }

        let stats = metrics.snapshot(100, 10240, 0);
        assert!((stats.hit_rate - 0.5).abs() < 0.001);
    }
}
