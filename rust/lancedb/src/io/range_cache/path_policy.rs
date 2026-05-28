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
///   - `data/{uuid}.lance`           → Cacheable (data files, used by table scans)
///   - `_indices/{uuid}/*.idx`       → Cacheable (native index files, used by indexed queries)
///   - Everything else                → Bypass
///
/// In Lance v2 native index format, indexed queries read vector data from
/// `_indices/{uuid}/auxiliary.idx` and `index.idx`, NOT from `data/*.lance`.
/// Without this rule, all indexed queries bypass the cache entirely.
pub struct PathPolicy;

impl PathPolicy {
    /// Evaluate the path and return a [`CacheDecision`].
    pub fn classify(path: &Path) -> CacheDecision {
        let s = path.as_ref();

        // Empty paths are not cacheable.
        if s.is_empty() {
            return CacheDecision::Bypass;
        }

        // "data/{uuid}.lance" — Lance data files (used by table scans / brute-force).
        // At runtime, S3 paths include a base/table prefix, e.g.
        // "bucket/table.lance/data/uuid.lance". We match if the path ends with
        // ".lance" and the immediate parent directory is "data".
        if s.ends_with(".lance") {
            if let Some(pos) = s.rfind("/data/") {
                let after_data = &s[pos + 6..]; // strip ".../data/"
                if !after_data.contains('/') {
                    return CacheDecision::Cacheable;
                }
            } else if s.starts_with("data/") {
                let inner = &s[5..]; // strip "data/"
                if !inner.contains('/') {
                    return CacheDecision::Cacheable;
                }
            }
        }

        // "_indices/{uuid}/*.idx" — Lance v2 native index files.
        // In v2, the auxiliary.idx contains a full copy of the vector data and
        // is the dominant I/O source during indexed queries (IVF, HNSW, etc.).
        // At runtime, S3 paths include a base/table prefix, e.g.
        // "bucket/table.lance/_indices/uuid/index.idx".
        if s.ends_with(".idx") {
            if let Some(pos) = s.rfind("/_indices/") {
                let after_indices = &s[pos + 10..]; // strip ".../_indices/"
                let slash_count = after_indices.chars().filter(|c| *c == '/').count();
                if slash_count == 1 {
                    return CacheDecision::Cacheable;
                }
            } else if s.starts_with("_indices/") {
                let inner = &s[9..]; // strip "_indices/"
                let slash_count = inner.chars().filter(|c| *c == '/').count();
                if slash_count == 1 {
                    return CacheDecision::Cacheable;
                }
            }
        }

        CacheDecision::Bypass
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- data/*.lance tests ---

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

    // --- _indices/*.idx tests ---

    #[test]
    fn test_index_file_cacheable() {
        let path = Path::from("_indices/0d4d066a-c01b-4adf-9513-ab45a03980a5/index.idx");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Cacheable);
    }

    #[test]
    fn test_auxiliary_idx_cacheable() {
        let path = Path::from("_indices/0d4d066a-c01b-4adf-9513-ab45a03980a5/auxiliary.idx");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Cacheable);
    }

    #[test]
    fn test_nested_index_file_bypass() {
        // "_indices/uuid/sub/index.idx" — nested, not cacheable
        let path = Path::from("_indices/uuid/sub/index.idx");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_index_dir_non_idx_bypass() {
        // "_indices/uuid/other" — not .idx extension
        let path = Path::from("_indices/uuid/metadata.json");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_index_no_uuid_bypass() {
        // "_indices/index.idx" — no uuid subdirectory
        let path = Path::from("_indices/index.idx");
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    // --- other bypass paths ---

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

    // --- S3 prefixed paths (runtime paths include base/table prefix) ---

    #[test]
    fn test_data_file_cacheable_with_s3_prefix() {
        let path = Path::from(
            "my-bucket/vector_bench_test.lance/data/550e8400-e29b-41d4-a716-446655440000.lance",
        );
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Cacheable);
    }

    #[test]
    fn test_index_file_cacheable_with_s3_prefix() {
        let path = Path::from(
            "my-bucket/vector_bench_test.lance/_indices/0d4d066a-c01b-4adf-9513-ab45a03980a5/index.idx",
        );
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Cacheable);
    }

    #[test]
    fn test_auxiliary_idx_cacheable_with_s3_prefix() {
        let path = Path::from(
            "my-bucket/vector_bench_test.lance/_indices/0d4d066a-c01b-4adf-9513-ab45a03980a5/auxiliary.idx",
        );
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Cacheable);
    }

    #[test]
    fn test_nested_data_file_bypass_with_s3_prefix() {
        let path = Path::from(
            "my-bucket/table.lance/data/subdir/file.lance",
        );
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_nested_index_file_bypass_with_s3_prefix() {
        let path = Path::from(
            "my-bucket/table.lance/_indices/uuid/sub/index.idx",
        );
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }

    #[test]
    fn test_manifest_bypass_with_s3_prefix() {
        let path = Path::from(
            "my-bucket/table.lance/_versions/1.manifest",
        );
        assert_eq!(PathPolicy::classify(&path), CacheDecision::Bypass);
    }
}
