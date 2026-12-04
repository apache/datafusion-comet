// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! A view of the runtime's Parquet metadata cache for the files of one object store.
//!
//! DataFusion keys its `FileMetadataCache` by a file's path within its store, and holds an entry
//! valid while the file's size and modification time are unchanged. A native plan can read
//! several stores through one runtime, and every file a scan lists carries the same modification
//! time, so two files of the same path and size in different stores would share an entry: the
//! second would be decoded with the first one's footer. The view puts the store in the key.

use datafusion::common::HashMap;
use std::sync::Arc;
use std::time::Duration;

use datafusion::common::{Result, TableReference};
use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadataCache};
use datafusion::execution::cache::{Cache, CacheEntryInfo};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use object_store::path::{Path, PathPart};

/// The metadata cache of `runtime_env` for the files of the store registered under `store`.
/// Everything that reads or writes the metadata of one file must use the same `store`, or it
/// will not see the others' entries.
pub(crate) fn store_metadata_cache(
    runtime_env: &RuntimeEnv,
    store: &ObjectStoreUrl,
) -> Arc<FileMetadataCache> {
    Arc::new(StoreMetadataCache {
        inner: runtime_env.cache_manager.get_file_metadata_cache(),
        store: store.as_str().to_string(),
    })
}

/// Reads and writes `inner` under keys that start with the store's URL as one path segment.
/// The memory budget, the entry count and `clear` are those of the whole cache.
struct StoreMetadataCache {
    inner: Arc<FileMetadataCache>,
    /// The store's URL, which is encoded into one path segment of the key.
    store: String,
}

impl StoreMetadataCache {
    fn key(&self, location: &Path) -> Path {
        Path::from_iter(
            std::iter::once(PathPart::from(self.store.as_str())).chain(location.parts()),
        )
    }

    /// The location within the store of an entry of the whole cache, if it is of this store.
    fn location(&self, key: &Path) -> Option<Path> {
        let mut parts = key.parts();
        (parts.next()? == PathPart::from(self.store.as_str())).then(|| Path::from_iter(parts))
    }
}

impl Cache<Path, CachedFileMetadataEntry> for StoreMetadataCache {
    fn get(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        self.inner.get(&self.key(key))
    }

    fn put(&self, key: &Path, value: CachedFileMetadataEntry) -> Option<CachedFileMetadataEntry> {
        self.inner.put(&self.key(key), value)
    }

    fn remove(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        self.inner.remove(&self.key(key))
    }

    fn contains_key(&self, key: &Path) -> bool {
        self.inner.contains_key(&self.key(key))
    }

    fn len(&self) -> usize {
        self.inner.len()
    }

    fn clear(&self) {
        self.inner.clear()
    }

    fn name(&self) -> String {
        self.inner.name()
    }

    fn cache_limit(&self) -> usize {
        self.inner.cache_limit()
    }

    fn update_cache_limit(&self, limit: usize) {
        self.inner.update_cache_limit(limit)
    }

    fn cache_ttl(&self) -> Option<Duration> {
        self.inner.cache_ttl()
    }

    fn update_cache_ttl(&self, ttl: Option<Duration>) {
        self.inner.update_cache_ttl(ttl)
    }

    fn drop_table_entries(&self, table_ref: &TableReference) -> Result<()> {
        self.inner.drop_table_entries(table_ref)
    }

    fn list_entries(&self) -> HashMap<Path, CacheEntryInfo<CachedFileMetadataEntry>> {
        self.inner
            .list_entries()
            .into_iter()
            .filter_map(|(key, entry)| Some((self.location(&key)?, entry)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::cache::cache_manager::FileMetadata;
    use object_store::ObjectMeta;
    use std::any::Any;

    struct Footer(u8);

    impl FileMetadata for Footer {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn memory_size(&self) -> usize {
            1
        }

        fn extra_info(&self) -> HashMap<String, String> {
            HashMap::new()
        }
    }

    fn entry(location: &Path, footer: u8) -> CachedFileMetadataEntry {
        let meta = ObjectMeta {
            location: location.clone(),
            last_modified: Default::default(),
            size: 10,
            e_tag: None,
            version: None,
        };
        CachedFileMetadataEntry::new(meta, Arc::new(Footer(footer)))
    }

    fn footer(entry: Option<CachedFileMetadataEntry>) -> Option<u8> {
        let entry = entry?;
        Some(entry.file_metadata.as_any().downcast_ref::<Footer>()?.0)
    }

    #[test]
    fn stores_do_not_share_the_entry_of_a_path() {
        let runtime_env = RuntimeEnv::default();
        let url = |url: &str| ObjectStoreUrl::parse(url).unwrap();
        let a = store_metadata_cache(&runtime_env, &url("s3://bucket-a"));
        let b = store_metadata_cache(&runtime_env, &url("s3://bucket-b"));
        let location = Path::from("t/part-0.parquet");

        a.put(&location, entry(&location, 1));
        assert_eq!(footer(a.get(&location)), Some(1));
        assert!(b.get(&location).is_none());
        assert!(!b.contains_key(&location));

        b.put(&location, entry(&location, 2));
        assert_eq!(footer(a.get(&location)), Some(1));
        assert_eq!(footer(b.get(&location)), Some(2));

        // Another view of the same store sees its entries, under the file's own location.
        let again = store_metadata_cache(&runtime_env, &url("s3://bucket-a"));
        assert_eq!(footer(again.get(&location)), Some(1));
        assert_eq!(
            again.list_entries().keys().collect::<Vec<_>>(),
            vec![&location]
        );

        assert_eq!(footer(a.remove(&location)), Some(1));
        assert_eq!(footer(b.get(&location)), Some(2));
    }
}
