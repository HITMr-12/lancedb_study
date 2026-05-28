// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Range-based data block cache for object store reads.
//!
//! Two-tier architecture:
//!   L1: In-memory (moka LRU cache, 512 MiB by default)
//!   L2: Disk-based (single file per entry, 4 GiB by default)
//!
//! Cache key: `"{store_prefix}:{path}:{start_offset}"`
//! Hit rule: strict offset matching — a query [q_start, q_end) hits iff a
//!   cached entry exists at key `path:q_start` and its length ≥ q_end - q_start.
//!   No range covering, no stitching, no merging of partial overlaps.

mod l1_cache;
mod l2_cache;
mod metrics;
mod path_policy;
mod singleflight;
mod store;
mod wrapper;

#[cfg(test)]
mod tests;

pub use l1_cache::L1Cache;
pub use l2_cache::L2Cache;
pub use metrics::{CacheMetrics, CacheStats};
pub use path_policy::{CacheDecision, PathPolicy};
pub use singleflight::SingleFlight;
pub use store::RangeCacheStore;
pub use wrapper::RangeCacheWrapper;

/// Configuration for the two-tier Range Cache.
#[derive(Clone, Debug)]
pub struct RangeCacheConfig {
    /// L1 in-memory cache max size in bytes (default: 512 MiB).
    pub l1_max_bytes: usize,
    /// L2 disk cache max size in bytes. 0 disables L2 (default: 4 GiB).
    pub l2_max_bytes: usize,
    /// Custom L2 cache directory. `None` uses the system cache directory.
    pub l2_dir: Option<std::path::PathBuf>,
    /// Minimum entry size in bytes to qualify for L2 promotion (default: 4096).
    pub l2_min_entry_bytes: usize,
    /// Time window after insertion during which a second access triggers L2
    /// promotion (default: 3 seconds).
    pub l2_promotion_delay: std::time::Duration,
    /// Optional threshold: queries reading more than this many bytes are
    /// treated as full-table scans and skip cache writes.
    /// Reserved for future use; ignored in v1.
    #[doc(hidden)]
    pub scan_admission_bytes: Option<usize>,
}

impl Default for RangeCacheConfig {
    fn default() -> Self {
        Self {
            l1_max_bytes: 512 * 1024 * 1024, // 512 MiB
            l2_max_bytes: 4 * 1024 * 1024 * 1024, // 4 GiB
            l2_dir: None,
            l2_min_entry_bytes: 4096,
            l2_promotion_delay: std::time::Duration::from_secs(3),
            scan_admission_bytes: None,
        }
    }
}
