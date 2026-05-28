// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use tokio::sync::RwLock;
use tracing::warn;

use super::RangeCacheConfig;

/// SHA-256 hash of key truncated to 16 hex chars for use as a file name.
fn key_hash(key: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(key.as_bytes());
    let result = hasher.finalize();
    hex::encode(&result[..8]) // 16 hex chars
}

/// Per-entry metadata held in memory.
struct L2Entry {
    /// Full file path on disk.
    file_path: PathBuf,
    /// File size in bytes (including checksum overhead).
    size: u64,
    /// Last modification time (used for LRU eviction).
    mtime: u64,
}

/// L2 disk cache: single file per entry, checksum-verified, mtime-based eviction.
///
/// NOTE: L2 is not supported on Windows. The atomic rename pattern used for
/// safe writes relies on Unix filesystem semantics. Set `l2_max_bytes=0` on
/// Windows to disable L2.
pub struct L2Cache {
    /// Root directory for L2 files.
    root: PathBuf,
    /// In-memory index: cache_key → file metadata.
    /// Avoids filesystem traversal during eviction.
    index: RwLock<HashMap<String, L2Entry>>,
    /// Total bytes currently stored on disk.
    total_bytes: AtomicU64,
    /// Configuration.
    config: RangeCacheConfig,
}

impl L2Cache {
    /// Create a new L2 cache.
    ///
    /// If `l2_max_bytes == 0`, L2 is disabled. All operations are no-ops.
    /// Returns an error only if L2 is enabled and directory creation fails;
    /// the caller should degrade to disabled L2 on error.
    pub fn new(config: &RangeCacheConfig) -> io::Result<Self> {
        let root = match &config.l2_dir {
            Some(dir) => dir.clone(),
            None => {
                let mut dir = std::env::temp_dir();
                dir.push("lancedb_range_cache_l2");
                dir
            }
        };

        if config.l2_max_bytes > 0 {
            std::fs::create_dir_all(&root)?;
        }

        Ok(Self {
            root,
            index: RwLock::new(HashMap::new()),
            total_bytes: AtomicU64::new(0),
            config: config.clone(),
        })
    }

    /// Create a disabled L2 stub (l2_max_bytes == 0, no disk I/O).
    pub fn disabled() -> Self {
        let mut root = std::env::temp_dir();
        root.push("lancedb_range_cache_l2_disabled");
        Self {
            root,
            index: RwLock::new(HashMap::new()),
            total_bytes: AtomicU64::new(0),
            config: RangeCacheConfig {
                l2_max_bytes: 0,
                ..Default::default()
            },
        }
    }

    /// Whether L2 is enabled.
    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.config.l2_max_bytes > 0
    }

    /// Check if a key already exists in L2 (index lookup, no disk I/O).
    pub async fn contains(&self, key: &str) -> bool {
        let idx = self.index.read().await;
        idx.contains_key(key)
    }

    /// Current total bytes stored on disk.
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes.load(Ordering::Relaxed)
    }

    /// Convert a cache key to a file path using 2-level directory bucketing.
    ///
    /// Example: key="s3://bucket/data/file.lance:4096"
    ///          → hash="a1b2c3d4e5f6g7h8"
    ///          → path="<root>/a1/b2/a1b2c3d4e5f6g7h8"
    fn file_path(&self, key: &str) -> PathBuf {
        let hash = key_hash(key);
        let (first, rest) = hash.split_at(2);
        let (second, name) = rest.split_at(2);
        self.root.join(first).join(second).join(name)
    }

    /// Compute xxHash64 of data.
    fn checksum(data: &[u8]) -> u64 {
        let mut hasher = xxhash_rust::xxh64::Xxh64::new(0);
        hasher.update(data);
        hasher.digest()
    }

    /// Write data to L2 disk.
    ///
    /// Called asynchronously after L1 insertion when:
    ///   1. data.len() >= l2_min_entry_bytes (>= 4KB)
    ///   2. The entry was accessed again within l2_promotion_delay (3s default)
    ///
    /// Writes atomically via tmp + rename to prevent partial reads.
    /// Skips if key already exists in L2 (avoids redundant writes).
    pub async fn put(&self, key: &str, data: &Bytes) -> io::Result<()> {
        if !self.is_enabled() {
            return Ok(());
        }
        if data.len() < self.config.l2_min_entry_bytes {
            return Ok(());
        }

        // Skip if key already exists in L2
        if self.contains(key).await {
            return Ok(());
        }

        let file_path = self.file_path(key);

        // Create parent directories
        if let Some(parent) = file_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        // Compute checksum and prepare file content: [data][8-byte xxHash64 LE]
        let cs = Self::checksum(data);
        let mut file_content = Vec::with_capacity(data.len() + 8);
        file_content.extend_from_slice(data);
        file_content.extend_from_slice(&cs.to_le_bytes());

        // Atomic write: tmp file → fsync → rename
        let tmp_path = file_path.with_extension("tmp");
        tokio::fs::write(&tmp_path, &file_content).await?;

        // Ensure data is on disk before rename (async to avoid blocking).
        // Uses sync_data to avoid unnecessary metadata flush.
        if let Ok(f) = tokio::fs::File::open(&tmp_path).await {
            f.sync_data().await?;
        }

        tokio::fs::rename(&tmp_path, &file_path).await?;

        // Update in-memory index
        let file_size = file_content.len() as u64;
        let mtime = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        {
            let mut idx = self.index.write().await;
            idx.insert(
                key.to_string(),
                L2Entry {
                    file_path,
                    size: file_size,
                    mtime,
                },
            );
            self.total_bytes.fetch_add(file_size, Ordering::Relaxed);
        }

        // Trigger eviction if needed
        self.evict_if_needed().await;
        Ok(())
    }

    /// Read from L2 disk.
    ///
    /// Returns `None` if the key is not found, the file is missing, or the
    /// checksum fails. The caller falls back to a remote fetch.
    ///
    /// On success, the cached data is returned. The caller should promote
    /// the result to L1.
    pub async fn get(&self, key: &str) -> io::Result<Option<Bytes>> {
        if !self.is_enabled() {
            return Ok(None);
        }

        let file_path = {
            let idx = self.index.read().await;
            idx.get(key).map(|e| e.file_path.clone())
        };

        let file_path = match file_path {
            Some(p) => p,
            None => return Ok(None),
        };

        // Read file
        let content = match tokio::fs::read(&file_path).await {
            Ok(c) => c,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                // File was deleted externally — clean up index
                let mut idx = self.index.write().await;
                if let Some(entry) = idx.remove(key) {
                    self.total_bytes.fetch_sub(entry.size, Ordering::Relaxed);
                }
                return Ok(None);
            }
            Err(e) => return Err(e),
        };

        if content.len() < 8 {
            // File too small to contain checksum — corrupt
            self.handle_corrupt(key, &file_path).await;
            return Ok(None);
        }

        // Split: [data][8-byte checksum]
        let data_len = content.len() - 8;
        let stored_checksum = u64::from_le_bytes(content[data_len..].try_into().unwrap());
        let data = &content[..data_len];
        let computed_checksum = Self::checksum(data);

        if stored_checksum != computed_checksum {
            warn!(
                "L2 checksum mismatch for key={}, file={}, stored={:x}, computed={:x}",
                key,
                file_path.display(),
                stored_checksum,
                computed_checksum
            );
            self.handle_corrupt(key, &file_path).await;
            return Ok(None);
        }

        // Success — update mtime for LRU ordering
        {
            let mut idx = self.index.write().await;
            if let Some(entry) = idx.get_mut(key) {
                entry.mtime = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
            }
        }

        Ok(Some(Bytes::copy_from_slice(data)))
    }

    /// Handle a corrupt or missing L2 file: remove index entry + delete file.
    async fn handle_corrupt(&self, key: &str, file_path: &Path) {
        let mut idx = self.index.write().await;
        if let Some(entry) = idx.remove(key) {
            self.total_bytes.fetch_sub(entry.size, Ordering::Relaxed);
        }
        let _ = tokio::fs::remove_file(file_path).await;
    }

    /// Evict oldest entries by mtime until total bytes ≤ l2_max_bytes * 0.8.
    ///
    /// The oldest (by mtime) files are deleted until usage drops below 80% of
    /// the limit. The 20% headroom prevents thrashing.
    async fn evict_if_needed(&self) {
        let max_bytes = self.config.l2_max_bytes as u64;
        if max_bytes == 0 {
            return;
        }

        let target_bytes = (max_bytes as f64 * 0.8) as u64;

        loop {
            let current = self.total_bytes.load(Ordering::Relaxed);
            if current <= max_bytes {
                break;
            }

            // Find the entry with the smallest mtime
            let victim_key = {
                let idx = self.index.read().await;
                idx.iter()
                    .min_by_key(|(_, e)| e.mtime)
                    .map(|(k, _)| k.clone())
            };

            let victim_key = match victim_key {
                Some(k) => k,
                None => break,
            };

            // Remove the victim
            let mut idx = self.index.write().await;
            if let Some(entry) = idx.remove(&victim_key) {
                self.total_bytes.fetch_sub(entry.size, Ordering::Relaxed);
                let _ = tokio::fs::remove_file(&entry.file_path).await;
            }

            if self.total_bytes.load(Ordering::Relaxed) <= target_bytes {
                break;
            }
        }
    }
}

impl Drop for L2Cache {
    fn drop(&mut self) {
        // Best-effort cleanup on drop.
        if self.is_enabled() && self.root.exists() {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::range_cache::RangeCacheConfig;

    fn make_config(l2_bytes: usize) -> RangeCacheConfig {
        // Use unique directory per test to avoid parallel test conflicts
        let test_dir = std::env::temp_dir().join(format!(
            "l2_test_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        RangeCacheConfig {
            l1_max_bytes: 1024 * 1024,
            l2_max_bytes: l2_bytes,
            l2_dir: Some(test_dir),
            l2_promotion_delay: std::time::Duration::from_secs(0), // instant for tests
            ..Default::default()
        }
    }

    fn cleanup(dir: &PathBuf) {
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_put_and_get() {
        let config = make_config(1024 * 1024);
        let dir = config.l2_dir.clone().unwrap();
        let l2 = L2Cache::new(&config).unwrap();

        let key = "s3://bucket:data/a.lance:100";
        let data = Bytes::from(vec![0xAB; 8192]);
        l2.put(key, &data).await.unwrap();

        let result = l2.get(key).await.unwrap().unwrap();
        assert_eq!(result, data);

        cleanup(&dir);
    }

    #[tokio::test]
    async fn test_small_entry_skipped() {
        let config = make_config(1024 * 1024);
        let dir = config.l2_dir.clone().unwrap();
        let l2 = L2Cache::new(&config).unwrap();

        let key = "s3://bucket:data/a.lance:100";
        let data = Bytes::from(vec![0xAB; 1024]); // < 4KB
        l2.put(key, &data).await.unwrap();

        // Small entry should not be written
        let result = l2.get(key).await.unwrap();
        assert!(result.is_none());

        cleanup(&dir);
    }

    #[tokio::test]
    async fn test_disabled() {
        let config = RangeCacheConfig {
            l2_max_bytes: 0,
            ..Default::default()
        };
        let l2 = L2Cache::new(&config).unwrap();
        assert!(!l2.is_enabled());

        let key = "s3://bucket:data/a.lance:100";
        let data = Bytes::from(vec![0xAB; 8192]);
        l2.put(key, &data).await.unwrap();
        let result = l2.get(key).await.unwrap();
        assert!(result.is_none());
        assert_eq!(l2.total_bytes(), 0);
    }

    #[tokio::test]
    async fn test_checksum_failure() {
        let config = make_config(1024 * 1024);
        let dir = config.l2_dir.clone().unwrap();
        let l2 = L2Cache::new(&config).unwrap();

        let key = "s3://bucket:data/a.lance:100";
        let data = Bytes::from(vec![0xAB; 8192]);

        // Write via L2
        l2.put(key, &data).await.unwrap();

        // Find the file and corrupt it
        let file_path = {
            let idx = l2.index.read().await;
            idx.get(key).unwrap().file_path.clone()
        };
        let mut content = tokio::fs::read(&file_path).await.unwrap();
        // Flip a byte in the data portion
        content[100] ^= 0xFF;
        tokio::fs::write(&file_path, &content).await.unwrap();

        // Get should detect corruption
        let result = l2.get(key).await.unwrap();
        assert!(result.is_none());

        cleanup(&dir);
    }

    #[tokio::test]
    async fn test_contains() {
        let config = make_config(1024 * 1024);
        let dir = config.l2_dir.clone().unwrap();
        let l2 = L2Cache::new(&config).unwrap();

        let key = "s3://bucket:data/a.lance:100";
        let data = Bytes::from(vec![0xAB; 8192]);

        assert!(!l2.contains(key).await);
        l2.put(key, &data).await.unwrap();
        assert!(l2.contains(key).await);

        cleanup(&dir);
    }

    #[tokio::test]
    async fn test_eviction() {
        let config = make_config(32 * 1024); // 32 KB max
        let dir = config.l2_dir.clone().unwrap();
        let l2 = L2Cache::new(&config).unwrap();

        // Write entries until eviction triggers
        for i in 0..10 {
            let key = format!("s3://bucket:data/a.lance:{}", i * 100);
            let data = Bytes::from(vec![0xAB; 8192]); // 8 KB each
            l2.put(&key, &data).await.unwrap();
            // Small delay so mtime differs
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        // After eviction, total bytes should be <= 32KB
        assert!(l2.total_bytes() <= 32 * 1024);

        cleanup(&dir);
    }
}
