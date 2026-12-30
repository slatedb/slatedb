use crate::error::Error;
use slatedb::db_cache::{foyer, moka, DefaultDbCache, SplitCache};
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

slatedb::db_cache_enum! {
    /// A cache that a bindings user creates directly. A split cache holds only these caches.
    pub(crate) enum LeafCache {
        Foyer(foyer::FoyerCache),
        Moka(moka::MokaCache),
    }
}

slatedb::db_cache_enum! {
    /// The cache kinds that the bindings can use. The builders use one type for all of them.
    pub(crate) enum CacheImpl {
        /// The default cache of a builder.
        Default(Arc<DefaultDbCache>),
        Leaf(Arc<LeafCache>),
        Split(SplitCache<LeafCache, LeafCache>),
    }
}

impl DbCache {
    /// Returns this cache as the `role` half of a split cache. Only a Foyer or Moka cache can be
    /// a half.
    fn leaf(&self, role: &str) -> Result<Arc<LeafCache>, Error> {
        match self.inner.as_ref() {
            CacheImpl::Leaf(leaf) => Ok(leaf.clone()),
            CacheImpl::Default(_) | CacheImpl::Split(_) => Err(Error::Invalid {
                message: format!("the {role} cache of a split cache must be a Foyer or Moka cache"),
            }),
        }
    }
}

#[uniffi::export]
impl DbCache {
    /// Creates a new Foyer based DB cache.
    #[uniffi::constructor]
    pub fn new_foyer_cache(options: FoyerCacheOptions) -> Result<Arc<Self>, Error> {
        Ok(Arc::new(Self {
            inner: Arc::new(CacheImpl::Leaf(Arc::new(LeafCache::Foyer(
                foyer::FoyerCache::new_with_opts(options.into()),
            )))),
        }))
    }

    /// Creates a new Moka based DB cache.
    #[uniffi::constructor]
    pub fn new_moka_cache(options: MokaCacheOptions) -> Result<Arc<Self>, Error> {
        Ok(Arc::new(Self {
            inner: Arc::new(CacheImpl::Leaf(Arc::new(LeafCache::Moka(
                moka::MokaCache::new_with_opts(options.into()),
            )))),
        }))
    }

    /// Creates a new split cache with separate block and metadata capacities.
    ///
    /// Each half must be a Foyer or Moka cache. A split cache cannot hold another split cache.
    #[uniffi::constructor]
    pub fn new_split_cache(
        block_cache: Arc<Self>,
        meta_cache: Arc<Self>,
    ) -> Result<Arc<Self>, Error> {
        let inner = Arc::new(CacheImpl::Split(
            SplitCache::new()
                .with_block_cache(Some(block_cache.leaf("block")?))
                .with_meta_cache(Some(meta_cache.leaf("meta")?))
                .build(),
        ));
        Ok(Arc::new(Self { inner }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn foyer_cache() -> Arc<DbCache> {
        DbCache::new_foyer_cache(FoyerCacheOptions {
            max_capacity: 1 << 20,
            shards: 1,
        })
        .unwrap()
    }

    #[test]
    fn split_cache_rejects_a_split_half() {
        let split = DbCache::new_split_cache(foyer_cache(), foyer_cache()).unwrap();
        let block = DbCache::new_split_cache(split.clone(), foyer_cache());
        assert!(matches!(block, Err(Error::Invalid { .. })));
        let meta = DbCache::new_split_cache(foyer_cache(), split);
        assert!(matches!(meta, Err(Error::Invalid { .. })));
    }
}
