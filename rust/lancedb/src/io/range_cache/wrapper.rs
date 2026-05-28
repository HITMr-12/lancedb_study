// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use lance::io::WrappingObjectStore;
use object_store::ObjectStore;

use super::store::RangeCacheStore;
use super::RangeCacheConfig;

/// Factory that creates [`RangeCacheStore`] instances for injection through
/// `ObjectStoreParams.object_store_wrapper`.
///
/// Application scenario:
/// ```ignore
/// let db = lancedb::connect("s3://bucket/db")
///     .range_cache_config(RangeCacheConfig {
///         l1_max_bytes: 512 * 1024 * 1024,
///         l2_max_bytes: 4 * 1024 * 1024 * 1024,
///         ..Default::default()
///     })
///     .execute()
///     .await?;
/// ```
#[derive(Debug)]
pub struct RangeCacheWrapper {
    config: RangeCacheConfig,
}

impl RangeCacheWrapper {
    pub fn new(config: RangeCacheConfig) -> Self {
        Self { config }
    }
}

impl WrappingObjectStore for RangeCacheWrapper {
    fn wrap(
        &self,
        store_prefix: &str,
        original: Arc<dyn ObjectStore>,
    ) -> Arc<dyn ObjectStore> {
        // `store_prefix` is provided by LanceDB during ObjectStore construction.
        // It typically contains the scheme + host (e.g. "s3://my-bucket").
        // We use it as the store_identity component of cache keys to prevent
        // cross-bucket false cache hits.
        Arc::new(RangeCacheStore::new(
            original,
            self.config.clone(),
            store_prefix.to_string(),
        ))
    }
}
