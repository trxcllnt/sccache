// Copyright 2016 Mozilla Foundation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::{
    cache::{Storage, StorageBuilder, multilevel::MultiLevelStorage, rate_limit::RateLimitStorage},
    config::{self, CacheMode, CacheType, Caches, WriteErrorPolicy, cache::RateLimits},
    errors::*,
};
use serde::{Deserialize, Serialize};
use std::{fmt, sync::Arc, time::Duration};

#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum StorageKind {
    #[default]
    Compilations,
}

impl fmt::Display for StorageKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Compilations => write!(f, "object"),
        }
    }
}

pub struct StorageArgs<I>
where
    I: Iterator<Item = Result<StorageBuilder>>,
{
    pub builders: I,
    pub skip_check: bool,
    pub rate_limit: RateLimits,
    pub read_timeout: Duration,
    pub write_timeout: Option<Duration>,
    pub write_policy: WriteErrorPolicy,
}

pub struct StorageBuilderFromCacheTypeIter<B>
where
    B: Into<Result<StorageBuilder>>,
{
    configs: Vec<B>,
    pos: usize,
}

impl<B> StorageBuilderFromCacheTypeIter<B>
where
    B: Into<Result<StorageBuilder>>,
{
    fn new(configs: Vec<B>) -> Self {
        Self { configs, pos: 0 }
    }
}

impl<B> Iterator for StorageBuilderFromCacheTypeIter<B>
where
    B: Into<Result<StorageBuilder>> + Clone,
{
    type Item = Result<StorageBuilder>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(config) = self.configs.get(self.pos) {
            self.pos += 1;
            Some(config.clone().into())
        } else {
            None
        }
    }
}

impl<'a> From<&'a Caches> for StorageArgs<StorageBuilderFromCacheTypeIter<CacheType>> {
    fn from(caches: &'a Caches) -> StorageArgs<StorageBuilderFromCacheTypeIter<CacheType>> {
        StorageArgs {
            builders: StorageBuilderFromCacheTypeIter::new(
                caches
                    .multilevel
                    .chain
                    .as_deref()
                    .map(|chain| {
                        chain
                            .iter()
                            .filter_map(|name| caches.configs.get(name))
                            .cloned()
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default(),
            ),
            skip_check: caches.skip_check,
            rate_limit: caches.rate_limit.clone(),
            read_timeout: Duration::from_secs(caches.read_timeout_secs),
            write_timeout: caches.write_timeout_secs.map(Duration::from_secs),
            write_policy: caches.multilevel.write_error_policy,
        }
    }
}

impl StorageKind {
    /// Create suitable `Storage` implementations from a list of storage configurations.
    pub async fn create<I, S: Into<StorageArgs<I>>>(
        &self,
        args: S,
        basedirs: &[Vec<u8>],
    ) -> Result<(Arc<dyn Storage>, CacheMode)>
    where
        I: Iterator<Item = Result<StorageBuilder>>,
    {
        let StorageArgs {
            builders,
            skip_check,
            rate_limit,
            read_timeout,
            write_timeout,
            write_policy,
        } = args.into();

        let kind = *self;

        let mut caches = vec![];

        for builder in builders {
            caches.push(
                builder?
                    .basedirs(basedirs.to_vec())
                    .skip_check(skip_check)
                    .storage_kind(kind)
                    .build()
                    .await
                    .inspect_err(|err| error!("storage init failed for {kind} cache: {err:?}"))?,
            );
        }

        // If any caches are enabled, remove the disabled ones
        caches.retain(|(storage, _)| storage.enabled());

        let (storage, rw_mode) = if caches.len() == 1 {
            caches[0].clone()
        } else if caches.len() > 1 {
            let caches = caches.into_iter().map(|(storage, _)| storage).collect();
            let storage = MultiLevelStorage::with_write_error_policy(caches, write_policy).await;
            let rw_mode = if skip_check {
                CacheMode::ReadWrite
            } else {
                storage.check().await?
            };
            (Arc::new(storage) as Arc<dyn Storage>, rw_mode)
        } else {
            // If we build only with `cargo build --no-default-features`
            // only use sccache with a local cache (no remote storage)
            StorageBuilder::from(config::cache::Disk::default())
                .basedirs(basedirs.to_vec())
                .skip_check(skip_check)
                .storage_kind(kind)
                .build()
                .await?
        };

        info!("Configured {kind} storage");

        let storage = if let Some(on_error_count) = rate_limit.on_error_count {
            RateLimitStorage::create(
                storage,
                read_timeout,
                write_timeout,
                on_error_count,
                Duration::from_secs(rate_limit.on_error_window_size_secs.unwrap_or(60)),
            )
        } else {
            storage
        };

        Ok((storage, rw_mode))
    }
}

#[cfg(test)]
mod test {

    use super::*;
    use crate::{
        cache::Cache,
        config::{CacheMode, ClientConfig},
        test::utils::single_threaded_runtime,
    };
    use async_trait::async_trait;
    use fs_err as fs;

    struct NoCheckStorage;

    #[async_trait]
    impl Storage for NoCheckStorage {
        async fn get(&self, _: &str) -> Result<Cache<opendal::Buffer>> {
            panic!("get() should not be called")
        }
        async fn del(&self, _: &str) -> Result<()> {
            panic!("del() should not be called")
        }
        async fn has(&self, _: &str) -> bool {
            panic!("has() should not be called")
        }
        async fn put(&self, _: &str, _: opendal::Buffer) -> Result<Duration> {
            panic!("put() should not be called")
        }
        async fn size(&self, _: &str) -> Result<u64> {
            panic!("size() should not be called")
        }
        async fn check(&self) -> Result<CacheMode> {
            panic!("check() should not be called")
        }
        async fn location(&self) -> String {
            "nowhere".into()
        }
        fn cache_type_name(&self) -> &'static str {
            "no-check"
        }
        async fn current_size(&self) -> Result<Option<u64>> {
            panic!("current_size() should not be called")
        }
        async fn max_size(&self) -> Result<Option<u64>> {
            panic!("max_size() should not be called")
        }
        fn enabled(&self) -> bool {
            true
        }
        fn basedirs(&self) -> &[Vec<u8>] {
            &[]
        }
    }

    impl From<NoCheckStorage> for StorageBuilder {
        fn from(storage: NoCheckStorage) -> Self {
            let storage = Arc::new(storage);
            Self::default()
                .enabled(true)
                .create_storage(move |_, _| Ok(storage.clone()))
        }
    }

    #[test]
    fn test_read_write_mode_local() {
        let runtime = single_threaded_runtime();

        // Use disk cache.
        let tempdir = crate::util::temp_dir()
            .context("Failed to create tempdir")
            .unwrap();

        let cache_dir = tempdir.path().join("cache");
        fs::create_dir(&cache_dir).unwrap();

        let make_config = |rw_mode| ClientConfig {
            cache: vec![
                config::cache::Disk {
                    dir: cache_dir.clone(),
                    rw_mode,
                    ..config::cache::Disk::default()
                }
                .into(),
            ]
            .into(),
            ..Default::default()
        };

        // Test Read Write
        {
            crate::util::block_on(&runtime, async {
                let config = make_config(CacheMode::ReadWrite);
                let storage = StorageKind::Compilations
                    .create(&config.cache, &[])
                    .await
                    .unwrap()
                    .0;
                storage.put("test1", "entry".into()).await.unwrap();
            });
        }

        // Test Read-only
        {
            crate::util::block_on(&runtime, async {
                let config = make_config(CacheMode::ReadOnly);
                let storage = StorageKind::Compilations
                    .create(&config.cache, &[])
                    .await
                    .unwrap()
                    .0;
                assert_eq!(
                    storage
                        .put("test1", "entry".into())
                        .await
                        .unwrap_err()
                        .to_string(),
                    "Cannot write to read-only storage"
                );
            });
        }
    }

    #[test]
    fn test_skip_cache_check() -> Result<()> {
        drop(env_logger::try_init());

        let runtime = single_threaded_runtime();

        crate::util::block_on(&runtime, async {
            StorageKind::Compilations
                .create(
                    StorageArgs {
                        builders: [Ok(NoCheckStorage.into())].into_iter(),
                        skip_check: true,
                        rate_limit: Default::default(),
                        read_timeout: Duration::from_secs(60),
                        write_timeout: None,
                        write_policy: Default::default(),
                    },
                    &[],
                )
                .await?;

            Ok(())
        })
    }

    #[test]
    fn test_skip_cache_check_multilevel() -> Result<()> {
        drop(env_logger::try_init());

        let runtime = single_threaded_runtime();

        crate::util::block_on(&runtime, async {
            StorageKind::Compilations
                .create(
                    StorageArgs {
                        builders: [Ok(NoCheckStorage.into()), Ok(NoCheckStorage.into())]
                            .into_iter(),
                        skip_check: true,
                        rate_limit: Default::default(),
                        read_timeout: Duration::from_secs(60),
                        write_timeout: None,
                        write_policy: Default::default(),
                    },
                    &[],
                )
                .await?;

            Ok(())
        })
    }

    #[test]
    #[cfg(feature = "s3")]
    fn test_operator_storage_s3_with_basedirs() {
        // Create S3 operator (doesn't need real credentials for this test)

        use crate::cache::RemoteStorage;

        let operator = crate::cache::s3::S3Cache::new(
            "test-bucket".to_string(),
            "test-prefix".to_string(),
            true, // no_credentials = true
        )
        .with_region(Some("us-east-1".to_string()))
        .build()
        .expect("Failed to create S3 cache operator");

        let basedirs = vec![b"/home/user/project".to_vec(), b"/opt/build".to_vec()];

        // Wrap with RemoteStorage
        let storage = RemoteStorage::new(operator, basedirs.clone());

        // Verify basedirs are stored and retrieved correctly
        let basedirs_actual = storage.basedirs();
        assert_eq!(basedirs_actual, basedirs.as_slice());
        assert_eq!(basedirs_actual.len(), 2);
        assert_eq!(basedirs_actual[0], b"/home/user/project".to_vec());
        assert_eq!(basedirs_actual[1], b"/opt/build".to_vec());
    }

    #[test]
    #[cfg(feature = "redis")]
    fn test_operator_storage_redis_with_basedirs() {
        // Create Redis operator

        use crate::cache::RemoteStorage;
        let operator = crate::cache::redis::RedisCache::build_single(
            "redis://localhost:6379",
            None,
            None,
            0,
            "test-prefix",
            0,
            10,
        )
        .expect("Failed to create Redis cache operator");

        let basedirs = vec![b"/workspace".to_vec()];

        // Wrap with RemoteStorage
        let storage = RemoteStorage::new(operator, basedirs.clone());

        // Verify basedirs work
        let basedirs_actual = storage.basedirs();
        assert_eq!(basedirs_actual, basedirs.as_slice());
        assert_eq!(basedirs_actual.len(), 1);
    }

    #[test]
    #[cfg(feature = "redis")]
    fn test_operator_storage_redis_with_read_only() {
        // Create Redis operator

        use crate::{
            cache::{RemoteStorage, readonly::ReadOnlyStorage},
            test::utils::Waiter,
        };
        let operator = crate::cache::redis::RedisCache::build_single(
            "redis://localhost:6379",
            None,
            None,
            0,
            "test-prefix",
            0,
            10,
        )
        .expect("Failed to create Redis cache operator");

        // Wrap with ReadOnlyStorage(RemoteStorage)
        let storage = ReadOnlyStorage::create(Arc::new(RemoteStorage::new(operator, vec![])));

        // Verify put fails
        let result = storage.put("test", opendal::Buffer::new()).wait();
        match result {
            Ok(_) => panic!("expected error, got success {result:?}"),
            Err(err) => assert!(err.to_string().contains("read-only")),
        }
    }
}
