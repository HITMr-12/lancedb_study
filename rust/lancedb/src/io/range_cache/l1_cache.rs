// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use bytes::Bytes;
use moka::future::Cache;

use super::RangeCacheConfig;

/// L1 in-memory cache backed by Moka LRU.
///
/// Cache keys are constructed by the caller (RangeCacheStore) and include
/// store_prefix, path, and offset to prevent cross-bucket false hits.
/// L1Cache itself is a pure KV store — it does not build keys from paths/offsets.
///
/// Hit rule: strict offset matching. A query at offset `q_start` with length
/// `q_len` hits iff a cached entry exists at the exact key with
/// `entry.len() >= q_len`. No range covering, no interval search.
pub struct L1Cache {
    /// Moka cache (None when l1_max_bytes == 0, i.e. disabled).
    cache: Option<Cache<String, Bytes>>,
}

impl L1Cache {
    /// Create a new L1 cache.
    ///
    /// Returns a disabled stub when `l1_max_bytes == 0` (all operations
    /// are no-ops). This avoids relying on Moka's behavior at max_capacity(0).
    pub fn new(config: &RangeCacheConfig) -> Self {
        if config.l1_max_bytes == 0 {
            return Self { cache: None };
        }

        let builder = Cache::builder()
            .max_capacity(config.l1_max_bytes as u64)
            .weigher(|_k: &String, v: &Bytes| -> u32 {
                v.len().try_into().unwrap_or(u32::MAX)
            });

        Self {
            cache: Some(builder.build()),
        }
    }

    /// Whether L1 is enabled.
    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.cache.is_some()
    }

    /// Exact key lookup — O(1) hash table access.
    ///
    /// `key` is the full cache key including store_prefix, path, and offset
    /// (constructed by RangeCacheStore::full_key).
    /// Returns `Some(Bytes)` if found and the entry length covers `req_len`.
    /// Returns a slice of the cached entry containing exactly `req_len` bytes.
    pub async fn get_exact(&self, key: &str, req_len: u64) -> Option<Bytes> {
        let cache = self.cache.as_ref()?;
        cache.get(&key.to_string()).await.and_then(|entry| {
            if entry.len() as u64 >= req_len {
                let requested_len = req_len as usize;
                Some(entry.slice(..requested_len))
            } else {
                None
            }
        })
    }

    /// Insert a cache entry.
    ///
    /// `key` is the full cache key including store_prefix, path, and offset.
    pub async fn insert(&self, key: &str, data: Bytes) {
        if let Some(cache) = &self.cache {
            cache.insert(key.to_string(), data).await;
        }
    }

    /// Current number of entries in L1.
    pub fn entry_count(&self) -> u64 {
        self.cache
            .as_ref()
            .map(|c| c.entry_count())
            .unwrap_or(0)
    }

    /// Approximate total bytes in L1.
    pub fn weighted_size(&self) -> u64 {
        self.cache
            .as_ref()
            .map(|c| c.weighted_size())
            .unwrap_or(0)
    }

    /// Invalidate all entries (for `clear()`).
    pub async fn clear(&self) {
        if let Some(cache) = &self.cache {
            cache.invalidate_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::range_cache::RangeCacheConfig;

    fn make_config(l1_bytes: usize) -> RangeCacheConfig {
        RangeCacheConfig {
            l1_max_bytes: l1_bytes,
            l2_max_bytes: 0,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_exact_hit_with_sub_slice() {
        let l1 = L1Cache::new(&make_config(1024 * 1024));
        let key = "s3://bucket:data/a.lance:0";

        l1.insert(key, Bytes::from(vec![0xFF; 4096])).await;

        let result = l1.get_exact(key, 2048).await;
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 2048);
    }

    #[tokio::test]
    async fn test_offset_mismatch_miss() {
        let l1 = L1Cache::new(&make_config(1024 * 1024));

        l1.insert("s3://b:data/a.lance:100", Bytes::from(vec![0xFF; 200]))
            .await;

        let result = l1.get_exact("s3://b:data/a.lance:200", 100).await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_entry_too_short() {
        let l1 = L1Cache::new(&make_config(1024 * 1024));

        l1.insert("s3://b:data/a.lance:0", Bytes::from(vec![0xFF; 100]))
            .await;

        // Same offset but request longer than cached entry
        let result = l1.get_exact("s3://b:data/a.lance:0", 200).await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_capacity_eviction() {
        let l1 = L1Cache::new(&make_config(1024)); // 1 KB

        l1.insert("key1", Bytes::from(vec![0xAA; 600])).await;
        l1.insert("key2", Bytes::from(vec![0xBB; 600])).await;

        // First entry may have been evicted (LRU)
        // Second entry should be present
        let r = l1.get_exact("key2", 100).await;
        assert!(r.is_some());
    }

    #[tokio::test]
    async fn test_disabled() {
        let l1 = L1Cache::new(&make_config(0));
        assert!(!l1.is_enabled());

        l1.insert("key", Bytes::from(vec![0xFF; 100])).await;
        let result = l1.get_exact("key", 100).await;
        assert!(result.is_none());
        assert_eq!(l1.entry_count(), 0);
        assert_eq!(l1.weighted_size(), 0);
    }

    #[tokio::test]
    async fn test_clear() {
        let l1 = L1Cache::new(&make_config(1024 * 1024));

        l1.insert("key1", Bytes::from(vec![0xFF; 100])).await;
        // Verify insertion by reading back rather than entry_count
        // (Moka's async entry_count may not be immediately consistent)
        assert!(l1.get_exact("key1", 100).await.is_some());

        l1.clear().await;
        assert!(l1.get_exact("key1", 100).await.is_none());
    }
}
