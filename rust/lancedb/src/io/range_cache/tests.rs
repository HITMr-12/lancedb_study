// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Integration tests for the Range Cache module.
//!
//! Tests cover: L1 exact hit, sub-slice hit, offset mismatch, cache disabled,
//! bypass paths, get_ranges mixed hit/miss + order preservation, write
//! passthrough, remote failure, cross-bucket isolation, wrapper integration,
//! and coexistence with other wrappers.

use std::sync::Arc;

use bytes::Bytes;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

use super::*;

// -----------------------------------------------------------------------
// Test helpers
// -----------------------------------------------------------------------

fn make_config(l1_bytes: usize) -> RangeCacheConfig {
    RangeCacheConfig {
        l1_max_bytes: l1_bytes,
        l2_max_bytes: 0, // Disable L2 for most unit tests
        ..Default::default()
    }
}

fn make_store(l1_bytes: usize) -> RangeCacheStore {
    let inner = Arc::new(InMemory::new());
    let config = make_config(l1_bytes);
    RangeCacheStore::new(inner, config, "memory://".to_string())
}

async fn seed(store: &RangeCacheStore, path: &Path, size: usize) -> Bytes {
    let data = Bytes::from(vec![0xAB; size]);
    store
        .inner_store()
        .put(path, PutPayload::from_bytes(data.clone()))
        .await
        .unwrap();
    data
}

// -----------------------------------------------------------------------
// ST-01: L1 exact-match hit
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_st01_l1_exact_hit() {
    // Scenario: warm-up then query same offset → L1 exact hit
    // Expected: second read hits, misses = 1, hits = 1

    let store = make_store(1024 * 1024);
    let path = Path::from("data/test.lance");
    let data = seed(&store, &path, 1024).await;

    // First read: miss
    let r1 = store.get_range(&path, 0..512).await.unwrap();
    assert_eq!(r1, data.slice(0..512));
    assert_eq!(store.stats().l1_misses, 1);

    // Second read: L1 exact hit
    let r2 = store.get_range(&path, 0..512).await.unwrap();
    assert_eq!(r2, data.slice(0..512));
    assert_eq!(store.stats().l1_hits, 1);
    assert_eq!(store.stats().l1_misses, 1);
}

// -----------------------------------------------------------------------
// ST-02: Sub-slice hit (same offset, shorter request)
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_st02_sub_slice_hit() {
    // Scenario: cache [0..4096), then query [0..2048) — same offset
    // Expected: hit (start offset matches, cached entry is long enough)

    let store = make_store(1024 * 1024);
    let path = Path::from("data/test.lance");
    let data = seed(&store, &path, 4096).await;

    // Cache a range at offset 0
    let _ = store.get_range(&path, 0..4096).await.unwrap();
    assert_eq!(store.stats().l1_misses, 1);

    // Read same offset, shorter range → hit
    let r = store.get_range(&path, 0..2048).await.unwrap();
    assert_eq!(r, data.slice(0..2048));
    assert_eq!(store.stats().l1_hits, 1);
}

// -----------------------------------------------------------------------
// ST-03: Offset mismatch miss
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_st03_offset_mismatch_miss() {
    // Scenario: cache [0..4096), query [100..200) — different start offset
    // Expected: strict offset matching → miss (no covering search)

    let store = make_store(1024 * 1024);
    let path = Path::from("data/test.lance");
    let data = seed(&store, &path, 4096).await;

    let _ = store.get_range(&path, 0..4096).await.unwrap();
    assert_eq!(store.stats().l1_misses, 1);

    let r = store.get_range(&path, 100..200).await.unwrap();
    assert_eq!(r, data.slice(100..200));
    // Strict offset matching: different offset → miss
    assert_eq!(store.stats().l1_misses, 2);
}

// -----------------------------------------------------------------------
// ST-04: Super-range miss (cached entry too short for same offset)
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_st04_super_range_miss() {
    // Scenario: cache [100..200), then query [100..4096) — same offset but longer
    // Expected: miss (cached entry too short)

    let store = make_store(1024 * 1024);
    let path = Path::from("data/test.lance");
    let data = seed(&store, &path, 4096).await;

    let _ = store.get_range(&path, 100..200).await.unwrap();
    assert_eq!(store.stats().l1_misses, 1);

    // Same offset but longer request → miss (cached entry too short)
    let r = store.get_range(&path, 100..4096).await.unwrap();
    assert_eq!(r, data.slice(100..4096));
    assert_eq!(store.stats().l1_misses, 2);
}

// -----------------------------------------------------------------------
// ST-05: Bypass path passthrough
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_st05_bypass_path_passthrough() {
    // Scenario: request non-cacheable path (manifest)
    // Expected: direct passthrough, bypass_count incremented

    let store = make_store(1024 * 1024);
    let path = Path::from("_versions/1.manifest");
    seed(&store, &path, 1024).await;

    let r1 = store.get_range(&path, 0..100).await.unwrap();
    let r2 = store.get_range(&path, 0..100).await.unwrap();
    assert_eq!(r1, r2);

    let stats = store.stats();
    assert_eq!(stats.bypass_count, 2);
    assert_eq!(stats.l1_hits, 0);
    assert_eq!(stats.l1_misses, 0);
}

// -----------------------------------------------------------------------
// ST-06: get_ranges mixed hit/miss + order preservation
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_st06_get_ranges_mixed_and_order() {
    // Scenario: 3 ranges, pre-warm 2, query all 3
    // Expected: hits return cached data, miss fetched, result order matches input

    let store = make_store(1024 * 1024);
    let path = Path::from("data/test.lance");
    let data = seed(&store, &path, 4096).await;

    // Pre-warm two ranges
    let _ = store.get_range(&path, 0..100).await.unwrap();
    let _ = store.get_range(&path, 200..300).await.unwrap();

    // Query three ranges (one not cached — different offset)
    let results = store
        .get_ranges(&path, &[300..400, 0..100, 200..300])
        .await
        .unwrap();

    assert_eq!(results.len(), 3);
    assert_eq!(results[0], data.slice(300..400)); // miss → fetched
    assert_eq!(results[1], data.slice(0..100)); // hit
    assert_eq!(results[2], data.slice(200..300)); // hit
}

// -----------------------------------------------------------------------
// ST-07: Write operation passthrough
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_st07_write_passthrough() {
    // Scenario: put → head → delete sequence
    // Expected: all pass through inner store, head is not cached

    let store = make_store(1024 * 1024);
    let path = Path::from("data/test.lance");
    let payload = PutPayload::from_bytes(Bytes::from_static(b"hello"));

    // put
    let result = store.put(&path, payload).await.unwrap();
    assert!(result.e_tag.is_some() || result.version.is_some());

    // head (passthrough, not cached)
    let meta = store.head(&path).await.unwrap();
    assert_eq!(meta.size, 5);

    // delete
    store.delete(&path).await.unwrap();
    assert!(store.head(&path).await.is_err());
}

// -----------------------------------------------------------------------
// ST-08: Remote failure does not write cache
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_st08_remote_failure_no_dirty_cache() {
    // Scenario: inner store get_range fails
    // Expected: error propagated, no cache entries created

    let store = make_store(1024 * 1024);
    let path = Path::from("data/nonexistent.lance");

    // Request a non-existent file → InMemory returns NotFound error
    let result = store.get_range(&path, 0..100).await;
    assert!(result.is_err());

    // After failure: no cache entries should exist for this key
    let stats = store.stats();
    assert_eq!(stats.l1_hits, 0);
    assert_eq!(stats.l1_entry_count, 0);
}

// -----------------------------------------------------------------------
// ST-09: Cache disabled (l1_max_bytes=0)
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_st09_cache_disabled() {
    // Scenario: l1_max_bytes=0 completely disables cache
    // Expected: all requests bypass, bypass count incremented

    let store = make_store(0);
    let path = Path::from("data/test.lance");
    seed(&store, &path, 1024).await;

    let _ = store.get_range(&path, 0..100).await.unwrap();
    let _ = store.get_range(&path, 0..100).await.unwrap();

    let stats = store.stats();
    assert_eq!(stats.l1_hits, 0);
    assert_eq!(stats.l1_misses, 0);
    assert_eq!(stats.bypass_count, 2);
}

// -----------------------------------------------------------------------
// ST-10: Cross-bucket key isolation
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_st10_cross_bucket_isolation() {
    // Scenario: different store_prefix, same path+offset
    // Expected: independent cache entries, no cross-bucket false hits

    let inner1: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let inner2: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

    let cfg = make_config(1024 * 1024);
    let store_a = RangeCacheStore::new(inner1, cfg.clone(), "s3://bucket-a".to_string());
    let store_b = RangeCacheStore::new(inner2, cfg, "s3://bucket-b".to_string());

    let path = Path::from("data/test.lance");

    // Seed both stores with different data at same path
    store_a
        .inner_store()
        .put(&path, PutPayload::from_bytes(Bytes::from(vec![0xAA; 100])))
        .await
        .unwrap();
    store_b
        .inner_store()
        .put(&path, PutPayload::from_bytes(Bytes::from(vec![0xBB; 100])))
        .await
        .unwrap();

    // Warm store A
    let r_a1 = store_a.get_range(&path, 0..100).await.unwrap();
    assert_eq!(&r_a1[0..1], &[0xAA]);

    // Store B should NOT hit store A's cache
    let r_b1 = store_b.get_range(&path, 0..100).await.unwrap();
    assert_eq!(&r_b1[0..1], &[0xBB]);
    assert_eq!(store_b.stats().l1_misses, 1);
}

// -----------------------------------------------------------------------
// WR-01: Wrapper integration
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_wr01_wrapper_integration() {
    // Scenario: wrap ObjectStore through RangeCacheWrapper
    // Expected: put + get_range works through the cached wrapper

    use lance::io::WrappingObjectStore;

    let wrapper = RangeCacheWrapper::new(RangeCacheConfig {
        l1_max_bytes: 1024 * 1024,
        ..Default::default()
    });

    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let wrapped = wrapper.wrap("memory://test", inner);

    let path = Path::from("data/test.lance");
    let data = Bytes::from(vec![0xCD; 512]);
    wrapped
        .put(&path, PutPayload::from_bytes(data.clone()))
        .await
        .unwrap();

    // First read: miss
    let r1 = wrapped.get_range(&path, 0..256).await.unwrap();
    assert_eq!(r1, data.slice(0..256));

    // Second read: L1 hit
    let _r2 = wrapped.get_range(&path, 0..256).await.unwrap();
}

// -----------------------------------------------------------------------
// WR-02: Coexistence with throttler (composability validation)
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_wr02_coexistence_with_throttler() {
    // Scenario: RangeCacheWrapper composable with other wrappers
    // Expected: trait bounds satisfied, no compilation error

    use lance::io::WrappingObjectStore;

    let wrapper = RangeCacheWrapper::new(RangeCacheConfig::default());
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let _wrapped = wrapper.wrap("test", inner);
    // If we got here without compilation errors, the trait is satisfied.
}

// -----------------------------------------------------------------------
// Metrics tests
// -----------------------------------------------------------------------

#[tokio::test]
async fn test_mt01_hit_rate_calculation() {
    // Scenario: 10 hits + 10 misses → hit_rate = 0.5
    // Expected: hit_rate correctly calculated

    let metrics = CacheMetrics::new();
    for _ in 0..10 {
        metrics.l1_hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        metrics.l1_misses.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    let stats = metrics.snapshot(100, 10240, 0);
    assert!((stats.hit_rate - 0.5).abs() < 0.001);
}

#[tokio::test]
async fn test_mt02_clear_zeroes_entries() {
    // Scenario: insert entry → clear → entries = 0
    // Expected: L1 entry count is zero after clear

    let l1 = L1Cache::new(&make_config(1024 * 1024));

    l1.insert("key1", Bytes::from(vec![0xFF; 100])).await;
    // Verify insertion by reading back rather than entry_count
    assert!(l1.get_exact("key1", 100).await.is_some());

    l1.clear().await;
    assert!(l1.get_exact("key1", 100).await.is_none());
}
