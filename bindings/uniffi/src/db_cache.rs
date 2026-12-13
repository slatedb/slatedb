use crate::error::Error;
use async_trait::async_trait;
use slatedb::db_cache::{
    foyer, moka, CacheFetch, CacheKind, CacheLoader, CachedEntry, CachedKey, SplitCache,
};
use std::sync::Arc;
use std::time::Duration;

/// Options for configuring Foyer DB cache.
#[derive(Clone, Debug, uniffi::Record)]
pub struct FoyerCacheOptions {
    pub max_capacity: u64,
    pub shards: u64,
}

impl From<FoyerCacheOptions> for foyer::FoyerCacheOptions {
    fn from(value: FoyerCacheOptions) -> Self {
        foyer::FoyerCacheOptions {
            max_capacity: value.max_capacity,
            shards: value.shards as usize,
        }
    }
}

/// Options for configuring Moka DB cache.
#[derive(Clone, Debug, uniffi::Record)]
pub struct MokaCacheOptions {
    pub max_capacity: u64,
    pub time_to_live: Option<u64>,
    pub time_to_idle: Option<u64>,
}

impl From<MokaCacheOptions> for moka::MokaCacheOptions {
    fn from(value: MokaCacheOptions) -> Self {
        moka::MokaCacheOptions {
            max_capacity: value.max_capacity,
            time_to_live: value.time_to_live.map(Duration::from_millis),
            time_to_idle: value.time_to_idle.map(Duration::from_millis),
        }
    }
}

/// Database cache used to store blocks in memory.
#[derive(uniffi::Object)]
pub struct DbCache {
    pub(crate) inner: Arc<CacheImpl>,
}

/// Concrete wrapper around a dynamic [`slatedb::db_cache::DbCache`] so the bindings'
/// builders and handles use a single cache type parameter.
pub(crate) struct CacheImpl(pub(crate) Arc<dyn slatedb::db_cache::DbCache>);

#[async_trait]
impl slatedb::db_cache::DbCache for CacheImpl {
    async fn get(
        &self,
        kind: CacheKind,
        key: &CachedKey,
    ) -> Result<Option<CachedEntry>, slatedb::Error> {
        self.0.get(kind, key).await
    }

    async fn insert(&self, key: CachedKey, value: CachedEntry) {
        self.0.insert(key, value).await
    }

    async fn remove(&self, key: &CachedKey) {
        self.0.remove(key).await
    }

    fn entry_count(&self) -> u64 {
        self.0.entry_count()
    }

    async fn close(&self) -> Result<(), slatedb::Error> {
        self.0.close().await
    }

    async fn flush_scope(&self, db_cache_id: u64) -> Result<(), slatedb::Error> {
        self.0.flush_scope(db_cache_id).await
    }

    async fn fetch(
        &self,
        kind: CacheKind,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        self.0.fetch(kind, key, loader).await
    }
}

#[uniffi::export]
impl DbCache {
    /// Creates a new Foyer based DB cache.
    #[uniffi::constructor]
    pub fn new_foyer_cache(options: FoyerCacheOptions) -> Result<Arc<Self>, Error> {
        Ok(Arc::new(Self {
            inner: Arc::new(CacheImpl(Arc::new(foyer::FoyerCache::new_with_opts(
                options.into(),
            )))),
        }))
    }

    /// Creates a new Moka based DB cache.
    #[uniffi::constructor]
    pub fn new_moka_cache(options: MokaCacheOptions) -> Result<Arc<Self>, Error> {
        Ok(Arc::new(Self {
            inner: Arc::new(CacheImpl(Arc::new(moka::MokaCache::new_with_opts(
                options.into(),
            )))),
        }))
    }

    /// Creates a new split cache with separate block and metadata capacities.
    #[uniffi::constructor]
    pub fn new_split_cache(
        block_cache: Arc<Self>,
        meta_cache: Arc<Self>,
    ) -> Result<Arc<Self>, Error> {
        let inner = Arc::new(CacheImpl(Arc::new(
            SplitCache::new()
                .with_block_cache(Some(block_cache.inner.0.clone()))
                .with_meta_cache(Some(meta_cache.inner.0.clone()))
                .build(),
        )));
        Ok(Arc::new(Self { inner }))
    }
}
