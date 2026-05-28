// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use object_store::path::Path;

/// Decision for a given object store path: cache it or bypass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheDecision {
    /// Path is cacheable — proceed with cache lookup.
    Cacheable,
    /// Path should bypass the cache entirely — delegate directly to inner store.
    Bypass,
}

/// Path policy: determines whether a given object-store path is eligible for
/// data-block caching.
///
/// Rules are based on Lance's directory layout conventions:
///   - `data/{uuid}.lance`  → Cacheable
///   - Everything else       → Bypass
pub struct PathPolicy;

impl PathPolicy {
    /// Evaluate the path and return a [`CacheDecision`].
    pub fn classify(path: &Path) -> CacheDecision {
        let s = path.as_ref();

        // Empty paths are not cacheable.
        if s.is_empty() {
            return CacheDecision::Bypass;
        }

        // Only exact "data/{uuid}.lance" pattern is cacheable.
        // Lance data files: "data/" prefix + ".lance" suffix
        if s.starts_with("data/") && s.ends_with(".lance") {
            // Exclude nested paths like "data/subdir/file.lance"
            // Lance always writes data files directly under data/:
            //   "data/550e8400-e29b-41d4-a716-446655440000.lance"
            let inner = &s[5..]; // strip "data/"
            if !inner.contains('/') {
                return CacheDecision::Cacheable;
            }
        }

        CacheDecision::Bypass
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_data_file_cacheable() {
        let path = Path::from("data/a1b2c3d4.lance");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Cacheable);
    }

    #[test]
    fn test_uuid_data_file_cacheable() {
        let path = Path::from("data/550e8400-e29b-41d4-a716-446655440000.lance");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Cacheable);
    }

    #[test]
    fn test_index_file_bypass() {
        let path = Path::from("_indices/uuid/index.idx");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_deletion_file_bypass() {
        let path = Path::from("_deletions/123.lance");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_manifest_bypass() {
        let path = Path::from("_versions/1.manifest");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_latest_manifest_bypass() {
        let path = Path::from("_latest.manifest");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_transaction_bypass() {
        let path = Path::from("_transactions/abc");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_refs_bypass() {
        let path = Path::from("_refs/main");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_non_lance_in_data_dir_bypass() {
        let path = Path::from("data/metadata.json");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_nested_data_path_bypass() {
        let path = Path::from("data/subdir/file.lance");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_data_prefix_no_lance_suffix_bypass() {
        let path = Path::from("data/temp_file");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_lance_suffix_no_data_prefix_bypass() {
        let path = Path::from("other/some.lance");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }
}
