// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::{Arc, Mutex};

use lance::io::WrappingObjectStore;
use object_store::ObjectStore;

use super::metrics::CacheStats;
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
    store: Arc<Mutex<Option<Arc<RangeCacheStore>>>>,
}

impl RangeCacheWrapper {
    pub fn new(config: RangeCacheConfig) -> Self {
        Self {
            config,
            store: Arc::new(Mutex::new(None)),
        }
    }

    /// Return cache statistics if the store has been created (i.e. `wrap()` called).
    pub fn stats(&self) -> Option<CacheStats> {
        self.store
            .lock()
            .unwrap()
            .as_ref()
            .map(|s| s.stats())
    }
}

impl WrappingObjectStore for RangeCacheWrapper {
    fn wrap(
        &self,
        store_prefix: &str,
        original: Arc<dyn ObjectStore>,
    ) -> Arc<dyn ObjectStore> {
        let store = Arc::new(RangeCacheStore::new(
            original,
            self.config.clone(),
            store_prefix.to_string(),
        ));
        *self.store.lock().unwrap() = Some(store.clone());
        store
    }
}
