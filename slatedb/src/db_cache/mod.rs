//! # DB Cache
//!
//! This module provides a pluggable caching solution for storing and retrieving
//! cached blocks, index and filters associated with SSTable IDs.
//!
//! There are currently two built-in cache implementations:
//! - [Foyer](crate::db_cache::foyer::FoyerCache): Requires the `foyer` feature flag. (Enabled by default)
//! - [Moka](crate::db_cache::moka::MokaCache): Requires the `moka` feature flag.
//!
//! ## Usage
//!
//! To use the cache, you need to configure the [DbOptions](crate::config::DbOptions) with the desired cache implementation.

use std::future::Future;
use std::ops::{Bound, RangeBounds};
#[cfg(feature = "foyer")]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use futures::future::BoxFuture;
use log::{debug, error, trace};
use parking_lot::Mutex;

use crate::db_cache::stats::DbCacheStats;
use crate::db_state::SsTableId;
use crate::filter_policy::NamedFilter;
use crate::format::block::Block;
use crate::format::sst_index::SsTableIndexOwned;
use crate::sst_stats::SstStats;
use slatedb_common::clock::SystemClock;
use slatedb_common::metrics::MetricsRecorderHelper;

#[cfg(feature = "foyer")]
pub mod foyer;
#[cfg(feature = "foyer")]
pub mod foyer_hybrid;
#[cfg(feature = "moka")]
pub mod moka;
mod serde;

/// The default max capacity for the user default cache. (64MB)
pub const DEFAULT_MAX_CAPACITY: u64 = 64 * 1024 * 1024;
pub const DEFAULT_BLOCK_CACHE_CAPACITY: u64 = 512 * 1024 * 1024;
pub const DEFAULT_META_CACHE_CAPACITY: u64 = 128 * 1024 * 1024;

/// A `FnOnce` returning a future that produces a [`CachedEntry`] on cache miss.
///
/// Used by [`DbCache::fetch`] to load an entry into the cache. The closure
/// is invoked at most once per concurrent fetch group; subsequent callers for the same key
/// receive the same result.
pub type CacheLoader =
    Box<dyn FnOnce() -> BoxFuture<'static, Result<CachedEntry, crate::Error>> + Send + 'static>;

/// Defines an enum with one cache per variant and implements [`DbCache`] for it. Each method
/// calls the cache in the variant. Use it to choose a cache at runtime.
///
/// A variant may carry doc comments.
///
/// ```
/// # #[cfg(all(feature = "foyer", feature = "moka"))]
/// slatedb::db_cache_enum! {
///     pub enum MyCache {
///         Foyer(slatedb::db_cache::foyer::FoyerCache),
///         Moka(slatedb::db_cache::moka::MokaCache),
///     }
/// }
/// ```
#[macro_export]
macro_rules! db_cache_enum {
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident {
            $(
                $(#[doc = $doc:literal])*
                $variant:ident($ty:ty $(,)?)
            ),* $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis enum $name {
            $(
                $(#[doc = $doc])*
                $variant($ty)
            ),*
        }

        impl $crate::db_cache::DbCache for $name {
            async fn get(
                &self,
                kind: $crate::db_cache::CacheKind,
                key: &$crate::db_cache::CachedKey,
            ) -> ::core::result::Result<
                ::core::option::Option<$crate::db_cache::CachedEntry>,
                $crate::Error,
            > {
                match *self {
                    $(Self::$variant(ref c) => {
                        $crate::db_cache::DbCache::get(c, kind, key).await
                    }),*
                }
            }

            async fn insert(
                &self,
                key: $crate::db_cache::CachedKey,
                value: $crate::db_cache::CachedEntry,
            ) {
                match *self {
                    $(Self::$variant(ref c) => {
                        $crate::db_cache::DbCache::insert(c, key, value).await
                    }),*
                }
            }

            async fn remove(&self, key: &$crate::db_cache::CachedKey) {
                match *self {
                    $(Self::$variant(ref c) => {
                        $crate::db_cache::DbCache::remove(c, key).await
                    }),*
                }
            }

            fn entry_count(&self) -> u64 {
                match *self {
                    $(Self::$variant(ref c) => {
                        $crate::db_cache::DbCache::entry_count(c)
                    }),*
                }
            }

            async fn close(&self) -> ::core::result::Result<(), $crate::Error> {
                match *self {
                    $(Self::$variant(ref c) => {
                        $crate::db_cache::DbCache::close(c).await
                    }),*
                }
            }

            async fn flush_scope(
                &self,
                db_cache_id: u64,
            ) -> ::core::result::Result<(), $crate::Error> {
                match *self {
                    $(Self::$variant(ref c) => {
                        $crate::db_cache::DbCache::flush_scope(c, db_cache_id).await
                    }),*
                }
            }

            async fn fetch(
                &self,
                kind: $crate::db_cache::CacheKind,
                key: $crate::db_cache::CachedKey,
                loader: $crate::db_cache::CacheLoader,
            ) -> ::core::result::Result<$crate::db_cache::CacheFetch, $crate::Error> {
                match *self {
                    $(Self::$variant(ref c) => {
                        $crate::db_cache::DbCache::fetch(c, kind, key, loader).await
                    }),*
                }
            }
        }
    };
}

pub use crate::db_cache_enum;

/// A placeholder [`DbCache`] for handles (such as [`SstReader`](crate::SstReader) or an unset
/// [`SplitCache`] half) configured without a cache. It has no values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NoDbCache {}

impl DbCache for NoDbCache {
    async fn get(
        &self,
        _kind: CacheKind,
        _key: &CachedKey,
    ) -> Result<Option<CachedEntry>, crate::Error> {
        match *self {}
    }
    async fn insert(&self, _key: CachedKey, _value: CachedEntry) {
        match *self {}
    }
    async fn remove(&self, _key: &CachedKey) {
        match *self {}
    }
    fn entry_count(&self) -> u64 {
        match *self {}
    }
    async fn close(&self) -> Result<(), crate::Error> {
        match *self {}
    }
    async fn flush_scope(&self, _db_cache_id: u64) -> Result<(), crate::Error> {
        match *self {}
    }
    async fn fetch(
        &self,
        _kind: CacheKind,
        _key: CachedKey,
        _loader: CacheLoader,
    ) -> Result<CacheFetch, crate::Error> {
        match *self {}
    }
}

/// The result of a cache lookup.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CacheLookup {
    /// The fetch loaded the entry from object storage.
    Miss,
    /// The cache supplied the entry, including through a concurrent fetch.
    Hit,
}

/// The SST section that a cache entry holds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CacheKind {
    /// A data block.
    Block,
    /// An SST index.
    Index,
    /// The filters of an SST.
    Filter,
    /// The stats of an SST.
    Stats,
}

impl CacheKind {
    /// Returns the name used in error logs.
    pub(crate) fn label(self) -> &'static str {
        match self {
            CacheKind::Block => "block",
            CacheKind::Index => "index",
            CacheKind::Filter => "filter",
            CacheKind::Stats => "stats",
        }
    }
}

/// A fetched entry and the result of its cache lookup.
#[derive(Clone)]
pub struct CacheFetch {
    /// The entry that the fetch returned.
    pub entry: CachedEntry,
    /// Whether the cache supplied the entry or the fetch loaded it.
    pub lookup: CacheLookup,
}

impl CacheFetch {
    /// Create a result for an entry that the cache supplied.
    pub fn hit(entry: CachedEntry) -> Self {
        Self {
            entry,
            lookup: CacheLookup::Hit,
        }
    }

    /// Create a result for an entry that the fetch loaded.
    pub fn miss(entry: CachedEntry) -> Self {
        Self {
            entry,
            lookup: CacheLookup::Miss,
        }
    }
}

/// A trait for slatedb's in-memory cache.
///
/// This trait defines the interface for an in-memory cache,
/// which is used to store and retrieve cached blocks, indices and filters
/// associated with SSTable IDs.
///
/// Example:
///
/// ```
/// use slatedb::{Db, Error};
/// use slatedb::db_cache::{CacheKind, DbCache, CachedEntry, CachedKey};
/// use slatedb::object_store::memory::InMemory;
/// use std::collections::HashMap;
/// use std::sync::{Arc, Mutex};
///
/// struct MyCache {
///     inner: Mutex<MyCacheInner>,
/// }
///
/// struct MyCacheInner {
///     data: HashMap<CachedKey, CachedEntry>,
///     usage: u64,
///     capacity: u64
/// }
///
/// impl MyCache {
///     pub fn new(capacity: u64) -> Self {
///         Self {
///             inner: Mutex::new(
///                 MyCacheInner{
///                     data: HashMap::new(),
///                     usage: 0,
///                     capacity,
///                 }
///             )
///         }
///     }
/// }
///
/// impl DbCache for MyCache {
///     async fn get(
///         &self,
///         _kind: CacheKind,
///         key: &CachedKey,
///     ) -> Result<Option<CachedEntry>, Error> {
///         let guard = self.inner.lock().unwrap();
///         Ok(guard.data.get(key).cloned())
///     }
///
///     async fn insert(&self, key: CachedKey, value: CachedEntry) {
///         let mut guard = self.inner.lock().unwrap();
///         guard.usage += value.size() as u64;
///         if let Some(v) = guard.data.insert(key, value) {
///             guard.usage -= v.size() as u64;
///         }
///     }
///
///     async fn remove(&self, key: &CachedKey) {
///         let mut guard = self.inner.lock().unwrap();
///         if let Some(v) = guard.data.remove(key) {
///             guard.usage -= v.size() as u64;
///         }
///     }
///
///     fn entry_count(&self) -> u64 {
///         let mut guard = self.inner.lock().unwrap();
///         guard.capacity
///     }
/// }
///
/// #[::tokio::main]
/// async fn main() {
///     let object_store = Arc::new(InMemory::new());
///     let cache = Arc::new(MyCache::new(128u64 * 1024 * 1024));
///     let db = Db::builder("/path/to/db", object_store)
///         .with_db_cache(cache, 0)
///         .build()
///         .await;
/// }
/// ```
pub trait DbCache: Send + Sync + 'static {
    /// Returns the entry for `key`, or `None` on a miss. `kind` tells which SST section the
    /// entry holds.
    fn get(
        &self,
        kind: CacheKind,
        key: &CachedKey,
    ) -> impl Future<Output = Result<Option<CachedEntry>, crate::Error>> + Send;
    /// Inserts `value` for `key`. Use [`CachedEntry::kind`] to inspect which SST section
    /// `value` holds.
    fn insert(&self, key: CachedKey, value: CachedEntry) -> impl Future<Output = ()> + Send;
    #[allow(dead_code)]
    fn remove(&self, key: &CachedKey) -> impl Future<Output = ()> + Send;
    #[allow(dead_code)]
    fn entry_count(&self) -> u64;

    /// Gracefully close the cache, flushing any in-memory state to disk.
    ///
    /// Implementations backed by hybrid (memory + disk) caches should use
    /// this to ensure cached entries survive process restarts. The default
    /// implementation is a no-op.
    ///
    /// SlateDB only invokes this on caches it created itself (the default
    /// cache built when none is configured). If you pass your own cache to
    /// [`with_db_cache`](crate::db::builder::DbBuilder::with_db_cache), you
    /// own it: close it yourself after closing every `Db` and `DbReader`
    /// that uses it. This allows a single cache to be safely shared across
    /// multiple databases without the first `close()` disabling it for the
    /// others.
    fn close(&self) -> impl Future<Output = Result<(), crate::Error>> + Send {
        async { Ok(()) }
    }

    /// Move every entry for this db_cache_id from memory to disk.
    fn flush_scope(
        &self,
        _db_cache_id: u64,
    ) -> impl Future<Output = Result<(), crate::Error>> + Send {
        async { Ok(()) }
    }

    /// Fetch an entry, invoking `loader` on cache miss.
    ///
    /// Custom implementations must report the lookup result in [`CacheFetch::lookup`].
    /// Return [`CacheLookup::Miss`] when this fetch loads the entry from object storage.
    /// Return [`CacheLookup::Hit`] when memory, disk, or a concurrent fetch supplies the entry.
    /// The cache wrapper uses this result to update hit and miss counters.
    /// It does not track whether the supplied loader runs.
    ///
    /// Implementations should deduplicate concurrent fetches: if multiple callers request the
    /// same key while it is being loaded, only one should run `loader` and the rest should
    /// share its result. The default implementation does **not** dedup; it simply does a
    /// get-miss-load-insert. Override in implementations whose backing cache exposes a
    /// dedup-aware fetch primitive (e.g. foyer's `Cache::fetch`).
    fn fetch(
        &self,
        kind: CacheKind,
        key: CachedKey,
        loader: CacheLoader,
    ) -> impl Future<Output = Result<CacheFetch, crate::Error>> + Send {
        async move {
            if let Some(entry) = self.get(kind, &key).await? {
                return Ok(CacheFetch::hit(entry));
            }
            let entry = loader().await?;
            self.insert(key, entry.clone()).await;
            Ok(CacheFetch::miss(entry))
        }
    }
}

impl<C: DbCache> DbCache for Arc<C> {
    fn get(
        &self,
        kind: CacheKind,
        key: &CachedKey,
    ) -> impl Future<Output = Result<Option<CachedEntry>, crate::Error>> + Send {
        (**self).get(kind, key)
    }

    fn insert(&self, key: CachedKey, value: CachedEntry) -> impl Future<Output = ()> + Send {
        (**self).insert(key, value)
    }

    fn remove(&self, key: &CachedKey) -> impl Future<Output = ()> + Send {
        (**self).remove(key)
    }

    fn entry_count(&self) -> u64 {
        (**self).entry_count()
    }

    fn close(&self) -> impl Future<Output = Result<(), crate::Error>> + Send {
        (**self).close()
    }

    fn flush_scope(
        &self,
        db_cache_id: u64,
    ) -> impl Future<Output = Result<(), crate::Error>> + Send {
        (**self).flush_scope(db_cache_id)
    }

    fn fetch(
        &self,
        kind: CacheKind,
        key: CachedKey,
        loader: CacheLoader,
    ) -> impl Future<Output = Result<CacheFetch, crate::Error>> + Send {
        (**self).fetch(kind, key, loader)
    }
}

/// An SST component that can be inserted into the block cache, either by
/// warming an existing SST via
/// [`DbCacheManagerOps::warm_sst`](crate::DbCacheManagerOps::warm_sst) or as
/// the SST is written via [`BlockCachePolicy`](crate::BlockCachePolicy).
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum CacheTarget {
    /// All filter blocks on the SST, if any exist.
    Filters,
    /// The SST index.
    Index,
    /// The SST stats block, if one exists.
    Stats,
    /// Data blocks whose key span overlaps the supplied key range.
    Data((Bound<Bytes>, Bound<Bytes>)),
}

impl CacheTarget {
    /// Every target: all data blocks, the index, the filters, and the stats.
    pub fn all() -> [Self; 4] {
        [
            Self::data::<&[u8], _>(..),
            Self::Index,
            Self::Filters,
            Self::Stats,
        ]
    }

    /// Convenience constructor for [`CacheTarget::Data`] that accepts any
    /// [`RangeBounds`], mirroring the `Db::scan` signature. Pass `..` to
    /// select all data blocks.
    pub fn data<K, T>(range: T) -> Self
    where
        K: AsRef<[u8]>,
        T: RangeBounds<K>,
    {
        let start = range
            .start_bound()
            .map(|b| Bytes::copy_from_slice(b.as_ref()));
        let end = range
            .end_bound()
            .map(|b| Bytes::copy_from_slice(b.as_ref()));
        CacheTarget::Data((start, end))
    }
}

/// Who owns a cache, and so who closes it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum CacheOwner {
    /// SlateDB made the cache. `Db::close` or `DbReader::close` closes it.
    Db,
    /// The caller passed the cache in and may share it, so SlateDB leaves it open.
    Caller,
}

/// A [`DbCache`] paired with its `db_cache_id` and [`CacheOwner`].
///
/// Built by [`with_db_cache`](crate::db::builder::DbBuilder::with_db_cache) and the default cache
/// setup to keep the cache, its scope id, and its ownership together internally, instead of
/// passing them around as separate, easily-mismatched fields.
pub(crate) struct DbCacheAndScope<C> {
    pub cache: Arc<C>,
    pub db_cache_id: u64,
    pub owner: CacheOwner,
}

impl<C> DbCacheAndScope<C> {
    pub(crate) fn new(cache: Arc<C>, db_cache_id: u64, owner: CacheOwner) -> Self {
        Self {
            cache,
            db_cache_id,
            owner,
        }
    }

    /// Changes the cache with `f` and keeps the id and the owner.
    pub(crate) fn map<C2>(self, f: impl FnOnce(Arc<C>) -> Arc<C2>) -> DbCacheAndScope<C2> {
        DbCacheAndScope::new(f(self.cache), self.db_cache_id, self.owner)
    }
}

/// A key used to identify a cached entry.
///
/// The key is composed of a scope ID (set per [`DbCacheWrapper`] instance), an SSTable ID,
/// and a block ID. `db_cache_id` is readable through [`Self::db_cache_id`]; the other fields stay
/// private to this module, so the SST/block layout is not exposed publicly.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct CachedKey {
    /// Scope identifier set per `DbCacheWrapper`, so multiple `Db` instances sharing
    /// one cache don't collide on WAL or compacted entries.
    pub(crate) db_cache_id: u64,
    pub(crate) sst_id: SsTableId,
    pub(crate) block_id: u64,
}

impl CachedKey {
    /// Returns the scope id this key belongs to.
    ///
    /// A [`DbCache`] implementation reads this to tell which keys belong
    /// to the scope passed to [`DbCache::flush_scope`].
    pub fn db_cache_id(&self) -> u64 {
        self.db_cache_id
    }

    fn with_scope(&self, db_cache_id: u64) -> Self {
        Self {
            db_cache_id,
            sst_id: self.sst_id,
            block_id: self.block_id,
        }
    }
}

impl From<(SsTableId, u64)> for CachedKey {
    fn from((sst_id, block_id): (SsTableId, u64)) -> Self {
        Self {
            db_cache_id: 0,
            sst_id,
            block_id,
        }
    }
}

/// A filter cached in its on-disk byte form, paired with the name of the
/// policy that produced it. Only produced by disk-cache deserialization
/// (`db_cache::serde`), which has no access to the configured filter
/// policies; converted to a [`NamedFilter`] by `TableStore::read_filters`
/// on the first hit after deserialization.
#[derive(Clone)]
pub(crate) struct EncodedCachedFilter {
    pub(crate) name: String,
    pub(crate) data: Bytes,
}

#[non_exhaustive]
#[derive(Clone)]
enum CachedItem {
    Block(Arc<Block>),
    SsTableIndex(Arc<SsTableIndexOwned>),
    Filters(Arc<[NamedFilter]>),
    EncodedFilters(Arc<[EncodedCachedFilter]>),
    SstStats(Arc<SstStats>),
}

/// A cached entry stored in the cache.
///
/// The entry stores data in an internal enum that represents the type of cached item.
/// The internal types of the entries that are stored in the cache are private,
/// so the implementation details of the cache are not exposed publicly.
#[derive(Clone)]
pub struct CachedEntry {
    item: CachedItem,
}

impl CachedEntry {
    /// Create a new `CachedEntry` with a clamped copy of the given block.
    pub(crate) fn with_block(block: &Block) -> Self {
        Self {
            item: CachedItem::Block(Arc::new(block.clamp_allocated_size())),
        }
    }

    /// Create a new `CachedEntry` that shares the given SSTable index. The
    /// index never refers to the read buffer, so it needs no clamped copy.
    pub(crate) fn with_sst_index(sst_index: Arc<SsTableIndexOwned>) -> Self {
        Self {
            item: CachedItem::SsTableIndex(sst_index),
        }
    }

    /// Create a new `CachedEntry` with clamped copies of the given decoded filters.
    pub(crate) fn with_filters(filters: &[NamedFilter]) -> Self {
        Self {
            item: CachedItem::Filters(
                filters
                    .iter()
                    .map(|nf| NamedFilter {
                        name: nf.name.clone(),
                        filter: nf.filter.clamp_allocated_size(),
                    })
                    .collect::<Vec<_>>()
                    .into(),
            ),
        }
    }

    /// Create a new `CachedEntry` with the given SST stats.
    pub(crate) fn with_sst_stats(stats: Arc<SstStats>) -> Self {
        Self {
            item: CachedItem::SstStats(stats),
        }
    }

    pub(crate) fn block(&self) -> Option<Arc<Block>> {
        match &self.item {
            CachedItem::Block(block) => Some(block.clone()),
            _ => None,
        }
    }

    pub(crate) fn sst_index(&self) -> Option<Arc<SsTableIndexOwned>> {
        match &self.item {
            CachedItem::SsTableIndex(sst_index) => Some(sst_index.clone()),
            _ => None,
        }
    }

    pub(crate) fn filters(&self) -> Option<Arc<[NamedFilter]>> {
        match &self.item {
            CachedItem::Filters(filters) => Some(filters.clone()),
            _ => None,
        }
    }

    pub(crate) fn encoded_filters(&self) -> Option<Arc<[EncodedCachedFilter]>> {
        match &self.item {
            CachedItem::EncodedFilters(filters) => Some(filters.clone()),
            _ => None,
        }
    }

    pub(crate) fn sst_stats(&self) -> Option<Arc<SstStats>> {
        match &self.item {
            CachedItem::SstStats(stats) => Some(stats.clone()),
            _ => None,
        }
    }

    /// Returns the SST section that this cached entry holds.
    ///
    /// This method is public to allow external cache implementations
    /// to route or apply policies by entry kind on insert or admission.
    pub fn kind(&self) -> CacheKind {
        match &self.item {
            CachedItem::Block(_) => CacheKind::Block,
            CachedItem::SsTableIndex(_) => CacheKind::Index,
            CachedItem::Filters(_) | CachedItem::EncodedFilters(_) => CacheKind::Filter,
            CachedItem::SstStats(_) => CacheKind::Stats,
        }
    }

    /// Returns the size of the cached entry in bytes.
    ///
    /// This method is public to allow external cache implementations
    /// to use it to implement custom weighers.
    pub fn size(&self) -> usize {
        match &self.item {
            CachedItem::Block(block) => block.size(),
            CachedItem::SsTableIndex(sst_index) => sst_index.size(),
            CachedItem::Filters(filters) => filters.iter().map(|nf| nf.filter.size()).sum(),
            CachedItem::EncodedFilters(filters) => filters.iter().map(|ef| ef.data.len()).sum(),
            CachedItem::SstStats(stats) => stats.size(),
        }
    }

    #[deprecated(
        since = "0.18.0",
        note = "Constructors clamp each entry. This method returns a clone."
    )]
    pub fn clamp_allocated_size(&self) -> Self {
        self.clone()
    }
}

pub struct SplitCache<B = NoDbCache, M = NoDbCache> {
    // Cache for block data
    block_cache: Option<Arc<B>>,
    // Cache for indices and filters
    meta_cache: Option<Arc<M>>,
}

impl SplitCache {
    pub fn new() -> Self {
        Self {
            block_cache: None,
            meta_cache: None,
        }
    }
}

impl<B, M> SplitCache<B, M> {
    pub fn with_block_cache<B2: DbCache>(self, cache: Option<Arc<B2>>) -> SplitCache<B2, M> {
        SplitCache {
            block_cache: cache,
            meta_cache: self.meta_cache,
        }
    }

    pub fn with_meta_cache<M2: DbCache>(self, cache: Option<Arc<M2>>) -> SplitCache<B, M2> {
        SplitCache {
            block_cache: self.block_cache,
            meta_cache: cache,
        }
    }

    pub fn build(self) -> Self {
        self
    }
}

impl Default for SplitCache {
    fn default() -> Self {
        Self::new()
    }
}

impl<B: DbCache, M: DbCache> DbCache for SplitCache<B, M> {
    async fn get(
        &self,
        kind: CacheKind,
        key: &CachedKey,
    ) -> Result<Option<CachedEntry>, crate::Error> {
        match kind {
            CacheKind::Block => match &self.block_cache {
                Some(cache) => cache.get(kind, key).await,
                None => Ok(None),
            },
            CacheKind::Index | CacheKind::Filter | CacheKind::Stats => match &self.meta_cache {
                Some(cache) => cache.get(kind, key).await,
                None => Ok(None),
            },
        }
    }

    async fn insert(&self, key: CachedKey, value: CachedEntry) {
        match &value.item {
            CachedItem::Block(_) => {
                if let Some(ref cache) = self.block_cache {
                    cache.insert(key, value).await;
                } else {
                    trace!("no block cache available for insertion");
                }
            }
            CachedItem::SsTableIndex(_) | CachedItem::Filters(_) | CachedItem::SstStats(_) => {
                if let Some(ref cache) = self.meta_cache {
                    cache.insert(key, value).await;
                } else {
                    trace!("no meta cache available for insertion");
                }
            }
            // EncodedFilters only exist as the transient output of
            // disk-cache deserialization, which happens inside the
            // underlying cache impl (foyer) and never flows back through
            // `SplitCache::insert`. A direct insert of an encoded entry
            // would indicate the invariant was bypassed.
            CachedItem::EncodedFilters(_) => {
                error!(
                    "SplitCache::insert called with EncodedFilters; encoded \
                     entries only exist inside foyer's deserialization path"
                );
                debug_assert!(false, "EncodedFilters in SplitCache::insert");
            }
        }
    }

    #[allow(dead_code)]
    async fn remove(&self, key: &CachedKey) {
        // Because `CachedKey` is uniquely identified by (scope ID, SST ID, offset), given a
        // `CachedKey`, it will only appear in the block cache or meta cache, which is safe and
        // will not cause duplicate deletion.
        if let Some(ref cache) = self.block_cache {
            cache.remove(key).await;
        }
        if let Some(ref cache) = self.meta_cache {
            cache.remove(key).await;
        }
    }

    fn entry_count(&self) -> u64 {
        self.block_cache.as_ref().map_or(0, |c| c.entry_count())
            + self.meta_cache.as_ref().map_or(0, |c| c.entry_count())
    }

    async fn close(&self) -> Result<(), crate::Error> {
        if let Some(ref cache) = self.block_cache {
            cache.close().await?;
        }
        if let Some(ref cache) = self.meta_cache {
            cache.close().await?;
        }
        Ok(())
    }

    async fn flush_scope(&self, db_cache_id: u64) -> Result<(), crate::Error> {
        let block_result = match &self.block_cache {
            Some(cache) => cache.flush_scope(db_cache_id).await,
            None => Ok(()),
        };
        let meta_result = match &self.meta_cache {
            Some(cache) => cache.flush_scope(db_cache_id).await,
            None => Ok(()),
        };
        block_result.and(meta_result)
    }

    async fn fetch(
        &self,
        kind: CacheKind,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, crate::Error> {
        match kind {
            CacheKind::Block => match &self.block_cache {
                Some(cache) => cache.fetch(kind, key, loader).await,
                None => loader().await.map(CacheFetch::miss),
            },
            CacheKind::Index | CacheKind::Filter | CacheKind::Stats => match &self.meta_cache {
                Some(cache) => cache.fetch(kind, key, loader).await,
                None => loader().await.map(CacheFetch::miss),
            },
        }
    }
}

/// Wraps a [`DbCache`] to add statistics, error logging, cache scoping, and ownership-aware
/// closing.
///
/// ## Ownership
/// [`CacheOwner::Db`] propagates [`DbCache::close`] to the wrapped cache; [`CacheOwner::Caller`]
/// leaves it open so a cache shared across instances stays usable until the caller closes it.
///
/// ## Scoping
/// When multiple `Db`/`DbReader` instances share the same underlying cache object, this
/// wrapper assigns a `db_cache_id` so their entries do not collide. All cache operations
/// transparently rewrite keys to include the wrapper's `db_cache_id`, isolating WAL and
/// compacted SST entries per wrapper.
///
/// `db_cache_id` is supplied by the caller at construction time (see
/// [`DbBuilder::with_db_cache`](crate::DbBuilder::with_db_cache)), not derived by SlateDB: pass
/// the same id across a legitimate reopen of the same logical database to recover its warm
/// entries, and different ids for logically different databases sharing the cache.
pub(crate) struct DbCacheWrapper<C = DefaultDbCache> {
    stats: DbCacheStats,
    system_clock: Arc<dyn SystemClock>,
    cache: Arc<C>,
    /// Decides whether [`DbCache::close`] closes the wrapped cache.
    owner: CacheOwner,
    /// Identifier applied to every key passed through this wrapper, supplied by
    /// the caller of [`Self::new`]. This prevents different `DbCacheWrapper`
    /// instances backed by different logical `Db`s from clobbering each other's entries
    /// in a cache they share. `0` is a valid choice when only one instance will ever
    /// use this cache.
    db_cache_id: u64,
    // Records the last time that the wrapper logged an error from the wrapped cache at error
    // level. Used to ensure we only log at error level once every ERROR_LOG_INTERVAL.
    last_err_log_time: Mutex<Option<DateTime<Utc>>>,
}

impl<C: DbCache> DbCacheWrapper<C> {
    pub(crate) fn new(
        cache: Arc<C>,
        recorder: &MetricsRecorderHelper,
        system_clock: Arc<dyn SystemClock>,
        db_cache_id: u64,
        owner: CacheOwner,
    ) -> Self {
        Self {
            stats: DbCacheStats::new(recorder),
            cache,
            owner,
            db_cache_id,
            last_err_log_time: Mutex::new(None),
            system_clock,
        }
    }

    /// Wraps `cache` for a store that has no `Db`. Scope id `0` does not change the keys, the
    /// metrics are no-ops, and [`DbCache::close`] leaves `cache` open. The wrapper still logs
    /// errors from `get` and `fetch`.
    pub(crate) fn unscoped(cache: Arc<C>) -> Arc<Self> {
        Arc::new(Self::new(
            cache,
            &MetricsRecorderHelper::noop(),
            Arc::new(slatedb_common::clock::DefaultSystemClock::default()),
            0,
            CacheOwner::Caller,
        ))
    }

    pub(crate) async fn flush_to_disk(&self) -> Result<(), crate::Error> {
        self.cache.flush_scope(self.db_cache_id).await
    }
}

// The minimum interval between which the wrapper logs cache errors at error level. This is used to
// ensure we don't spam the logs on non-transient errors from the cache.
const ERROR_LOG_INTERVAL: TimeDelta = TimeDelta::seconds(1);

impl<C: DbCache> DbCacheWrapper<C> {
    fn scoped_key(&self, key: &CachedKey) -> CachedKey {
        key.with_scope(self.db_cache_id)
    }

    fn record_fetch_outcome(&self, kind: CacheKind, result: &Result<CacheFetch, crate::Error>) {
        let (hit, miss) = self.stats.hit_miss(kind);
        match result {
            Ok(CacheFetch {
                lookup: CacheLookup::Miss,
                ..
            }) => miss.increment(1),
            Ok(CacheFetch {
                lookup: CacheLookup::Hit,
                ..
            }) => hit.increment(1),
            Err(err) => self.record_get_err(kind.label(), err),
        }
    }

    fn record_get_err(&self, block_type: &str, err: &crate::Error) {
        let log_at_err = {
            let mut guard = self.last_err_log_time.lock();
            match *guard {
                None => {
                    *guard = Some(self.system_clock.now());
                    true
                }
                Some(t) if self.system_clock.now() - t > ERROR_LOG_INTERVAL => {
                    *guard = Some(self.system_clock.now());
                    true
                }
                _ => false,
            }
        };
        if log_at_err {
            error!(
                "error getting block from cache [block_type={} error={:?}]",
                block_type, err
            );
        } else {
            debug!(
                "error getting block from cache [block_type={} error={:?}]",
                block_type, err
            );
        }
        self.stats.get_error.increment(1);
    }
}

impl<C: DbCache> DbCache for DbCacheWrapper<C> {
    async fn get(
        &self,
        kind: CacheKind,
        key: &CachedKey,
    ) -> Result<Option<CachedEntry>, crate::Error> {
        let scoped_key = self.scoped_key(key);
        let entry = match self.cache.get(kind, &scoped_key).await {
            Ok(e) => e,
            Err(err) => {
                self.record_get_err(kind.label(), &err);
                return Err(err);
            }
        };
        let (hit, miss) = self.stats.hit_miss(kind);
        if entry.is_some() {
            hit.increment(1);
        } else {
            miss.increment(1);
        }
        Ok(entry)
    }

    async fn insert(&self, key: CachedKey, value: CachedEntry) {
        let scoped_key = self.scoped_key(&key);
        self.cache.insert(scoped_key, value).await;
    }

    #[allow(dead_code)]
    async fn remove(&self, key: &CachedKey) {
        let scoped_key = self.scoped_key(key);
        self.cache.remove(&scoped_key).await
    }

    fn entry_count(&self) -> u64 {
        self.cache.entry_count()
    }

    async fn close(&self) -> Result<(), crate::Error> {
        match self.owner {
            CacheOwner::Db => self.cache.close().await,
            CacheOwner::Caller => Ok(()),
        }
    }

    async fn fetch(
        &self,
        kind: CacheKind,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, crate::Error> {
        let scoped_key = self.scoped_key(&key);
        let result = self.cache.fetch(kind, scoped_key, loader).await;
        self.record_fetch_outcome(kind, &result);
        result
    }
}

/// Tracks whether this caller ran the loader.
#[cfg(feature = "foyer")]
#[derive(Clone)]
struct LoaderRan(Arc<AtomicBool>);

#[cfg(feature = "foyer")]
impl LoaderRan {
    fn was_called(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

#[cfg(feature = "foyer")]
fn instrumented_loader(loader: CacheLoader) -> (CacheLoader, LoaderRan) {
    let flag = Arc::new(AtomicBool::new(false));
    let flag_for_closure = flag.clone();
    let wrapped: CacheLoader = Box::new(move || {
        flag_for_closure.store(true, Ordering::Relaxed);
        loader()
    });
    (wrapped, LoaderRan(flag))
}

#[cfg(feature = "foyer")]
type DefaultInnerCache = foyer::FoyerCache;
#[cfg(all(not(feature = "foyer"), feature = "moka"))]
type DefaultInnerCache = moka::MokaCache;
#[cfg(not(any(feature = "foyer", feature = "moka")))]
type DefaultInnerCache = NoDbCache;

/// The cache that a database uses when the caller sets no cache. It is a [`SplitCache`] of
/// `foyer` caches, `moka` caches, or no caches, in that order of preference.
///
/// Because Cargo feature unification can enable `foyer` elsewhere in a workspace, callers that
/// supply an explicit cache should name `Db<MyCache>` rather than relying on `DefaultDbCache`
/// matching a particular feature-selected backend.
pub type DefaultDbCache = SplitCache<DefaultInnerCache, DefaultInnerCache>;

pub(crate) fn new_default_db_cache() -> DefaultDbCache {
    SplitCache::new()
        .with_block_cache(default_inner_cache(DEFAULT_BLOCK_CACHE_CAPACITY))
        .with_meta_cache(default_inner_cache(DEFAULT_META_CACHE_CAPACITY))
}

#[cfg(feature = "foyer")]
fn default_inner_cache(max_capacity: u64) -> Option<Arc<DefaultInnerCache>> {
    Some(Arc::new(foyer::FoyerCache::new_with_opts(
        foyer::FoyerCacheOptions {
            max_capacity,
            ..Default::default()
        },
    )))
}

#[cfg(all(not(feature = "foyer"), feature = "moka"))]
fn default_inner_cache(max_capacity: u64) -> Option<Arc<DefaultInnerCache>> {
    Some(Arc::new(moka::MokaCache::new_with_opts(
        moka::MokaCacheOptions {
            max_capacity,
            time_to_live: None,
            time_to_idle: None,
        },
    )))
}

#[cfg(not(any(feature = "foyer", feature = "moka")))]
fn default_inner_cache(_max_capacity: u64) -> Option<Arc<DefaultInnerCache>> {
    None
}

pub mod stats {
    use slatedb_common::metrics::{CounterFn, MetricsRecorderHelper};
    use std::sync::Arc;

    macro_rules! dbcache_stat_name {
        ($suffix:expr) => {
            concat!("slatedb.db_cache.", $suffix)
        };
    }

    pub const ACCESS_COUNT: &str = dbcache_stat_name!("access_count");
    pub const ERROR_COUNT: &str = dbcache_stat_name!("error_count");

    pub(super) struct DbCacheStats {
        pub(super) filter_hit: Arc<dyn CounterFn>,
        pub(super) filter_miss: Arc<dyn CounterFn>,
        pub(super) index_hit: Arc<dyn CounterFn>,
        pub(super) index_miss: Arc<dyn CounterFn>,
        pub(super) data_block_hit: Arc<dyn CounterFn>,
        pub(super) data_block_miss: Arc<dyn CounterFn>,
        pub(super) stats_hit: Arc<dyn CounterFn>,
        pub(super) stats_miss: Arc<dyn CounterFn>,
        pub(super) get_error: Arc<dyn CounterFn>,
    }

    impl DbCacheStats {
        pub(super) fn hit_miss(
            &self,
            kind: super::CacheKind,
        ) -> (&Arc<dyn CounterFn>, &Arc<dyn CounterFn>) {
            use super::CacheKind;
            match kind {
                CacheKind::Block => (&self.data_block_hit, &self.data_block_miss),
                CacheKind::Index => (&self.index_hit, &self.index_miss),
                CacheKind::Filter => (&self.filter_hit, &self.filter_miss),
                CacheKind::Stats => (&self.stats_hit, &self.stats_miss),
            }
        }

        pub(super) fn new(recorder: &MetricsRecorderHelper) -> Self {
            Self {
                filter_hit: recorder
                    .counter(ACCESS_COUNT)
                    .labels(&[("entry_kind", "filter"), ("result", "hit")])
                    .register(),
                filter_miss: recorder
                    .counter(ACCESS_COUNT)
                    .labels(&[("entry_kind", "filter"), ("result", "miss")])
                    .register(),
                index_hit: recorder
                    .counter(ACCESS_COUNT)
                    .labels(&[("entry_kind", "index"), ("result", "hit")])
                    .register(),
                index_miss: recorder
                    .counter(ACCESS_COUNT)
                    .labels(&[("entry_kind", "index"), ("result", "miss")])
                    .register(),
                data_block_hit: recorder
                    .counter(ACCESS_COUNT)
                    .labels(&[("entry_kind", "data_block"), ("result", "hit")])
                    .register(),
                data_block_miss: recorder
                    .counter(ACCESS_COUNT)
                    .labels(&[("entry_kind", "data_block"), ("result", "miss")])
                    .register(),
                stats_hit: recorder
                    .counter(ACCESS_COUNT)
                    .labels(&[("entry_kind", "stats"), ("result", "hit")])
                    .register(),
                stats_miss: recorder
                    .counter(ACCESS_COUNT)
                    .labels(&[("entry_kind", "stats"), ("result", "miss")])
                    .register(),
                get_error: recorder.counter(ERROR_COUNT).register(),
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod test_utils {
    use crate::db_cache::CacheKind;
    use crate::db_cache::{CachedEntry, CachedKey, DbCache};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    /// A cache that always returns an error from get operations.
    pub(crate) struct FailingCache;

    impl DbCache for FailingCache {
        async fn get(
            &self,
            _kind: CacheKind,
            _: &CachedKey,
        ) -> Result<Option<CachedEntry>, crate::Error> {
            Err(
                crate::error::SlateDBError::from(Arc::new(std::io::Error::other("injected error")))
                    .into(),
            )
        }
        async fn insert(&self, _: CachedKey, _: CachedEntry) {}
        async fn remove(&self, _: &CachedKey) {}
        fn entry_count(&self) -> u64 {
            0
        }
        async fn flush_scope(&self, _: u64) -> Result<(), crate::Error> {
            Err(
                crate::error::SlateDBError::from(Arc::new(std::io::Error::other("injected error")))
                    .into(),
            )
        }
    }

    pub(crate) struct TestCache {
        items: Mutex<HashMap<CachedKey, CachedEntry>>,
        spilled: Mutex<HashMap<CachedKey, CachedEntry>>,
    }

    impl TestCache {
        pub(crate) fn new() -> Self {
            Self {
                items: Mutex::new(HashMap::new()),
                spilled: Mutex::new(HashMap::new()),
            }
        }

        pub(crate) fn keys(&self) -> Vec<CachedKey> {
            self.items.lock().unwrap().keys().cloned().collect()
        }

        pub(crate) fn spilled_keys(&self) -> Vec<CachedKey> {
            self.spilled.lock().unwrap().keys().cloned().collect()
        }
    }

    impl DbCache for TestCache {
        async fn get(
            &self,
            _kind: CacheKind,
            key: &CachedKey,
        ) -> Result<Option<CachedEntry>, crate::Error> {
            let guard = self.items.lock().unwrap();
            Ok(guard.get(key).cloned())
        }

        async fn insert(&self, key: CachedKey, value: CachedEntry) {
            let mut guard = self.items.lock().unwrap();
            guard.insert(key, value);
        }

        async fn remove(&self, key: &CachedKey) {
            let mut guard = self.items.lock().unwrap();
            guard.remove(key);
        }

        fn entry_count(&self) -> u64 {
            let guard = self.items.lock().unwrap();
            guard.iter().count() as u64
        }

        async fn flush_scope(&self, db_cache_id: u64) -> Result<(), crate::Error> {
            let mut items = self.items.lock().unwrap();
            let matching: Vec<CachedKey> = items
                .keys()
                .filter(|k| k.db_cache_id == db_cache_id)
                .cloned()
                .collect();
            let mut spilled = self.spilled.lock().unwrap();
            for key in matching {
                if let Some(value) = items.remove(&key) {
                    spilled.insert(key, value);
                }
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CacheKind, CacheOwner};

    use crate::db_cache::{
        CacheFetch, CacheLoader, CacheLookup, CachedEntry, CachedKey, DbCache, DbCacheWrapper,
        SplitCache,
    };
    use crate::db_state::SsTableId;
    use crate::filter_policy::{BloomFilterPolicy, FilterPolicy, NamedFilter};
    use crate::format::sst::BlockBuilder;
    use slatedb_common::clock::DefaultSystemClock;

    #[cfg(feature = "foyer")]
    use super::foyer::FoyerCache;
    #[cfg(feature = "foyer")]
    use super::foyer_hybrid::FoyerHybridCache;
    #[cfg(feature = "moka")]
    use super::moka::MokaCache;
    use crate::db_cache::test_utils::TestCache;
    use crate::format::sst::{EncodedSsTable, SsTableFormat};
    use crate::test_utils::build_test_sst;
    use crate::types::{RowEntry, ValueDeletable};
    #[cfg(feature = "foyer")]
    use foyer::HybridCacheBuilder;
    use rstest::{fixture, rstest};
    use slatedb_common::metrics::{
        lookup_metric_with_labels, DefaultMetricsRecorder, MetricLevel, MetricsRecorderHelper,
    };
    use std::sync::Arc;
    use ulid::Ulid;

    const SST_ID: SsTableId = SsTableId::new(Ulid::from_parts(0u64, 0u128));

    #[tokio::test]
    async fn test_wrapper_counts_reported_fetch_lookup() {
        struct ReportedLookupCache {
            lookup: CacheLookup,
            entry: CachedEntry,
        }

        impl DbCache for ReportedLookupCache {
            async fn get(
                &self,
                _: CacheKind,
                _: &CachedKey,
            ) -> Result<Option<CachedEntry>, crate::Error> {
                panic!("The wrapper must call fetch.");
            }
            async fn insert(&self, _: CachedKey, _: CachedEntry) {}
            async fn remove(&self, _: &CachedKey) {}
            fn entry_count(&self) -> u64 {
                0
            }
            async fn fetch(
                &self,
                _: CacheKind,
                _: CachedKey,
                _: CacheLoader,
            ) -> Result<CacheFetch, crate::Error> {
                Ok(CacheFetch {
                    entry: self.entry.clone(),
                    lookup: self.lookup,
                })
            }
        }

        for lookup in [CacheLookup::Miss, CacheLookup::Hit] {
            for (kind, expected_entry_kind) in [
                (CacheKind::Block, "data_block"),
                (CacheKind::Index, "index"),
                (CacheKind::Filter, "filter"),
                (CacheKind::Stats, "stats"),
            ] {
                let recorder = Arc::new(DefaultMetricsRecorder::new());
                let helper = MetricsRecorderHelper::new(recorder.clone(), MetricLevel::default());
                let mut builder = BlockBuilder::new_latest(4096);
                assert!(builder
                    .add(RowEntry::new_value(b"key", b"value", 0))
                    .unwrap());
                let entry = CachedEntry::with_block(&builder.build().unwrap());
                let block = entry.block().unwrap();
                let cache = DbCacheWrapper::new(
                    Arc::new(ReportedLookupCache { lookup, entry }),
                    &helper,
                    Arc::new(DefaultSystemClock::default()),
                    1,
                    CacheOwner::Db,
                );
                let key = CachedKey::from((SST_ID, 0));
                let loader: CacheLoader =
                    Box::new(|| panic!("This cache supplies its own result."));
                let fetch = cache.fetch(kind, key, loader).await.unwrap();
                assert_eq!(fetch.lookup, lookup);
                assert!(Arc::ptr_eq(&fetch.entry.block().unwrap(), &block));
                for entry_kind in ["data_block", "index", "filter", "stats"] {
                    for (result, expected_lookup) in
                        [("hit", CacheLookup::Hit), ("miss", CacheLookup::Miss)]
                    {
                        let expected = i64::from(
                            entry_kind == expected_entry_kind && lookup == expected_lookup,
                        );
                        assert_eq!(
                            lookup_metric_with_labels(
                                &recorder,
                                super::stats::ACCESS_COUNT,
                                &[("entry_kind", entry_kind), ("result", result)],
                            ),
                            Some(expected),
                            "kind={kind:?}, lookup={lookup:?}, entry_kind={entry_kind}, result={result}",
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_fetch_lookup_outcomes_test_cache() {
        check_fetch_lookup_outcomes(Arc::new(TestCache::new()), true).await;
    }

    #[tokio::test]
    async fn test_fetch_lookup_outcomes_arc() {
        check_fetch_lookup_outcomes(Arc::new(Arc::new(TestCache::new())), true).await;
    }

    #[tokio::test]
    async fn test_fetch_lookup_outcomes_split_cache() {
        check_fetch_lookup_outcomes(Arc::new(SplitCache::new()), false).await;
    }

    #[tokio::test]
    async fn test_fetch_lookup_outcomes_split_cache_with_delegates() {
        let cache = SplitCache::new()
            .with_block_cache(Some(Arc::new(TestCache::new())))
            .with_meta_cache(Some(Arc::new(TestCache::new())));
        check_fetch_lookup_outcomes(Arc::new(cache), true).await;
    }

    #[cfg(feature = "foyer")]
    #[tokio::test]
    async fn test_fetch_lookup_outcomes_foyer() {
        check_fetch_lookup_outcomes(Arc::new(FoyerCache::new()), true).await;
    }

    #[cfg(feature = "foyer")]
    #[tokio::test]
    async fn test_fetch_lookup_outcomes_foyer_hybrid() {
        let cache = FoyerHybridCache::new_with_cache(
            HybridCacheBuilder::new()
                .memory(1024 * 1024)
                .with_weighter(|_, v: &CachedEntry| v.size())
                .storage()
                .build()
                .await
                .unwrap(),
        );
        check_fetch_lookup_outcomes(Arc::new(cache), true).await;
    }

    #[cfg(feature = "moka")]
    #[tokio::test]
    async fn test_fetch_lookup_outcomes_moka() {
        check_fetch_lookup_outcomes(Arc::new(MokaCache::new()), true).await;
    }

    async fn check_fetch_lookup_outcomes<C: DbCache>(cache: Arc<C>, retains_entries: bool) {
        let kinds = [
            CacheKind::Block,
            CacheKind::Index,
            CacheKind::Filter,
            CacheKind::Stats,
        ];
        for (offset, kind) in kinds.into_iter().enumerate() {
            let key = CachedKey::from((SST_ID, offset as u64));
            let mut builder = BlockBuilder::new_latest(4096);
            assert!(builder
                .add(RowEntry::new_value(b"key", b"value", 0))
                .unwrap());
            let block = Arc::new(builder.build().unwrap());
            for attempt in 0..2 {
                let entry = CachedEntry::with_block(&block);
                let loader: CacheLoader = Box::new(move || Box::pin(async move { Ok(entry) }));
                let fetch = cache.fetch(kind, key.clone(), loader).await.unwrap();
                assert_eq!(
                    fetch.lookup,
                    if attempt == 0 || !retains_entries {
                        CacheLookup::Miss
                    } else {
                        CacheLookup::Hit
                    }
                );
                assert_eq!(fetch.entry.block().unwrap().size(), block.size());
            }
        }
    }

    #[cfg(feature = "foyer")]
    #[tokio::test]
    async fn test_concurrent_fetch_lookup() {
        let cache = FoyerCache::new();
        let key = CachedKey::from((SST_ID, 0));
        let loader_started = Arc::new(tokio::sync::Notify::new());
        let release_loader = Arc::new(tokio::sync::Notify::new());
        let loader: CacheLoader = {
            let loader_started = loader_started.clone();
            let release_loader = release_loader.clone();
            Box::new(move || {
                Box::pin(async move {
                    loader_started.notify_one();
                    release_loader.notified().await;
                    let mut builder = BlockBuilder::new_latest(4096);
                    assert!(builder
                        .add(RowEntry::new_value(b"key", b"value", 0))
                        .unwrap());
                    Ok(CachedEntry::with_block(&builder.build().unwrap()))
                })
            })
        };
        let first = cache.fetch(CacheKind::Block, key.clone(), loader);
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        loader_started.notified().await;

        let second = cache.fetch(
            CacheKind::Block,
            key,
            Box::new(|| panic!("The concurrent fetch must share the first loader.")),
        );
        tokio::pin!(second);
        assert!(futures::poll!(&mut second).is_pending());
        release_loader.notify_one();

        let first = first.await.unwrap();
        let second = second.await.unwrap();
        assert_eq!(first.lookup, CacheLookup::Miss);
        assert_eq!(second.lookup, CacheLookup::Hit);
        assert!(Arc::ptr_eq(
            &first.entry.block().unwrap(),
            &second.entry.block().unwrap()
        ));
    }

    #[rstest]
    #[tokio::test]
    async fn test_should_count_filter_hits(
        cache: (TestWrapper, Arc<DefaultMetricsRecorder>),
        #[future(awt)] sst: EncodedSsTable,
    ) {
        let (cache, registry) = cache;
        // given:
        let key = CachedKey::from((SST_ID, 12345u64));
        cache
            .insert(key.clone(), CachedEntry::with_filters(&sst.filters))
            .await;

        for i in 1..4 {
            // when:
            let _ = cache.get(CacheKind::Filter, &key).await;

            // then:
            assert_eq!(
                Some(0),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "filter"), ("result", "miss")]
                )
            );
            assert_eq!(
                Some(i as i64),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "filter"), ("result", "hit")]
                )
            );
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_should_count_filter_misses(cache: (TestWrapper, Arc<DefaultMetricsRecorder>)) {
        let (cache, registry) = cache;
        // given:
        let key = CachedKey::from((SST_ID, 12345u64));

        for i in 1..4 {
            // when:
            let _ = cache.get(CacheKind::Filter, &key).await;

            // then:
            assert_eq!(
                Some(i as i64),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "filter"), ("result", "miss")]
                )
            );
            assert_eq!(
                Some(0),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "filter"), ("result", "hit")]
                )
            );
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_should_count_index_hits(
        cache: (TestWrapper, Arc<DefaultMetricsRecorder>),
        #[future(awt)] sst: EncodedSsTable,
    ) {
        let (cache, registry) = cache;
        // given:
        let key = CachedKey::from((SST_ID, 12345u64));
        cache
            .insert(
                key.clone(),
                CachedEntry::with_sst_index(Arc::clone(&sst.index)),
            )
            .await;

        for i in 1..4 {
            // when:
            let _ = cache.get(CacheKind::Index, &key).await;

            // then:
            assert_eq!(
                Some(0),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "index"), ("result", "miss")]
                )
            );
            assert_eq!(
                Some(i as i64),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "index"), ("result", "hit")]
                )
            );
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_should_count_index_misses(cache: (TestWrapper, Arc<DefaultMetricsRecorder>)) {
        let (cache, registry) = cache;
        // given:
        let key = CachedKey::from((SST_ID, 12345u64));

        for i in 1..4 {
            // when:
            let _ = cache.get(CacheKind::Index, &key).await;

            // then:
            assert_eq!(
                Some(i as i64),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "index"), ("result", "miss")]
                )
            );
            assert_eq!(
                Some(0),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "index"), ("result", "hit")]
                )
            );
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_should_count_data_block_hits(
        cache: (TestWrapper, Arc<DefaultMetricsRecorder>),
        sst_format: SsTableFormat,
        #[future(awt)] sst: EncodedSsTable,
    ) {
        let (cache, registry) = cache;
        // given:
        let data = sst.remaining_as_bytes();
        let block = sst_format
            .read_block_raw(&sst.info, &sst.index, 0, &data)
            .await
            .unwrap();
        let key = CachedKey::from((SST_ID, 12345u64));
        cache
            .insert(key.clone(), CachedEntry::with_block(&block))
            .await;

        for i in 1..4 {
            // when:
            let _ = cache.get(CacheKind::Block, &key).await;

            // then:
            assert_eq!(
                Some(0),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "data_block"), ("result", "miss")]
                )
            );
            assert_eq!(
                Some(i as i64),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "data_block"), ("result", "hit")]
                )
            );
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_should_count_data_block_misses(
        cache: (TestWrapper, Arc<DefaultMetricsRecorder>),
    ) {
        let (cache, registry) = cache;
        // given:
        let key = CachedKey::from((SST_ID, 12345u64));

        for i in 1..4 {
            // when:
            let _ = cache.get(CacheKind::Block, &key).await;

            // then:
            assert_eq!(
                Some(i as i64),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "data_block"), ("result", "miss")]
                )
            );
            assert_eq!(
                Some(0),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "data_block"), ("result", "hit")]
                )
            );
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_should_count_stats_hits(cache: (TestWrapper, Arc<DefaultMetricsRecorder>)) {
        let (cache, registry) = cache;
        // given:
        let key = CachedKey::from((SST_ID, 12345u64));
        let stats = crate::sst_stats::SstStats::default();
        cache
            .insert(key.clone(), CachedEntry::with_sst_stats(Arc::new(stats)))
            .await;

        for i in 1..4 {
            // when:
            let _ = cache.get(CacheKind::Stats, &key).await;

            // then:
            assert_eq!(
                Some(0),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "stats"), ("result", "miss")]
                )
            );
            assert_eq!(
                Some(i as i64),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "stats"), ("result", "hit")]
                )
            );
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_should_count_stats_misses(cache: (TestWrapper, Arc<DefaultMetricsRecorder>)) {
        let (cache, registry) = cache;
        // given:
        let key = CachedKey::from((SST_ID, 12345u64));

        for i in 1..4 {
            // when:
            let _ = cache.get(CacheKind::Stats, &key).await;

            // then:
            assert_eq!(
                Some(i as i64),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "stats"), ("result", "miss")]
                )
            );
            assert_eq!(
                Some(0),
                lookup_metric_with_labels(
                    &registry,
                    super::stats::ACCESS_COUNT,
                    &[("entry_kind", "stats"), ("result", "hit")]
                )
            );
        }
    }

    #[tokio::test]
    async fn test_should_count_get_errors() {
        // given: a cache that always returns errors
        let recorder = Arc::new(DefaultMetricsRecorder::new());
        let helper = MetricsRecorderHelper::new(recorder.clone(), MetricLevel::default());
        let failing_cache = Arc::new(super::test_utils::FailingCache);
        let cache = DbCacheWrapper::new(
            failing_cache,
            &helper,
            Arc::new(DefaultSystemClock::default()),
            1,
            CacheOwner::Db,
        );
        let key = CachedKey::from((SST_ID, 12345u64));

        // when: get returns an error for each kind
        let _ = cache.get(CacheKind::Block, &key).await;
        let _ = cache.get(CacheKind::Index, &key).await;
        let _ = cache.get(CacheKind::Filter, &key).await;
        let _ = cache.get(CacheKind::Stats, &key).await;

        // then:
        assert_eq!(
            slatedb_common::metrics::lookup_metric(&recorder, super::stats::ERROR_COUNT),
            Some(4)
        );
    }

    #[tokio::test]
    async fn test_cache_wrapper_scopes_keys() {
        let recorder_a = MetricsRecorderHelper::noop();
        let recorder_b = MetricsRecorderHelper::noop();
        let system_clock = Arc::new(DefaultSystemClock::default());
        let shared_cache = Arc::new(TestCache::new());
        let cache_a = DbCacheWrapper::new(
            shared_cache.clone(),
            &recorder_a,
            system_clock.clone(),
            1,
            CacheOwner::Caller,
        );
        let cache_b = DbCacheWrapper::new(
            shared_cache.clone(),
            &recorder_b,
            system_clock,
            2,
            CacheOwner::Caller,
        );
        assert_ne!(cache_a.db_cache_id, cache_b.db_cache_id);

        let policy = BloomFilterPolicy::new(1);
        let mut builder = policy.builder();
        builder.add_entry(&RowEntry::new(
            bytes::Bytes::from_static(b"a"),
            ValueDeletable::Value(bytes::Bytes::new()),
            0,
            None,
            None,
        ));
        let filter = builder.build();
        let named = NamedFilter {
            name: BloomFilterPolicy::NAME.to_string(),
            filter,
        };
        let key = CachedKey::from((SST_ID, 1u64));

        cache_a
            .insert(
                key.clone(),
                CachedEntry::with_filters(std::slice::from_ref(&named)),
            )
            .await;

        assert!(cache_a
            .get(CacheKind::Filter, &key)
            .await
            .unwrap()
            .is_some());
        assert!(cache_b
            .get(CacheKind::Filter, &key)
            .await
            .unwrap()
            .is_none());

        cache_b
            .insert(key.clone(), CachedEntry::with_filters(&[named]))
            .await;

        assert_eq!(2, shared_cache.entry_count());
    }

    #[tokio::test]
    async fn test_cache_wrapper_scopes_index_entries() {
        let recorder_a = MetricsRecorderHelper::noop();
        let recorder_b = MetricsRecorderHelper::noop();
        let system_clock = Arc::new(DefaultSystemClock::default());
        let shared_cache = Arc::new(TestCache::new());
        let cache_a = DbCacheWrapper::new(
            shared_cache.clone(),
            &recorder_a,
            system_clock.clone(),
            1,
            CacheOwner::Caller,
        );
        let cache_b = DbCacheWrapper::new(
            shared_cache.clone(),
            &recorder_b,
            system_clock,
            2,
            CacheOwner::Caller,
        );

        let sst = build_test_sst(&SsTableFormat::default(), 1).await;
        let index = sst.index;
        let key = CachedKey::from((SST_ID, 2u64));

        cache_a
            .insert(key.clone(), CachedEntry::with_sst_index(Arc::clone(&index)))
            .await;

        assert!(cache_a.get(CacheKind::Index, &key).await.unwrap().is_some());
        assert!(cache_b.get(CacheKind::Index, &key).await.unwrap().is_none());

        cache_b
            .insert(key.clone(), CachedEntry::with_sst_index(Arc::clone(&index)))
            .await;

        assert_eq!(2, shared_cache.entry_count());
    }

    #[tokio::test]
    async fn test_cache_wrapper_scopes_block_entries() {
        let recorder_a = MetricsRecorderHelper::noop();
        let recorder_b = MetricsRecorderHelper::noop();
        let system_clock = Arc::new(DefaultSystemClock::default());
        let shared_cache = Arc::new(TestCache::new());
        let cache_a = DbCacheWrapper::new(
            shared_cache.clone(),
            &recorder_a,
            system_clock.clone(),
            1,
            CacheOwner::Caller,
        );
        let cache_b = DbCacheWrapper::new(
            shared_cache.clone(),
            &recorder_b,
            system_clock,
            2,
            CacheOwner::Caller,
        );

        let mut builder = BlockBuilder::new_latest(4096);
        assert!(builder.add(RowEntry::new_value(b"k1", b"v1", 0)).unwrap());
        let block = Arc::new(builder.build().unwrap());
        let key = CachedKey::from((SST_ID, 3u64));

        cache_a
            .insert(key.clone(), CachedEntry::with_block(&block))
            .await;

        assert!(cache_a.get(CacheKind::Block, &key).await.unwrap().is_some());
        assert!(cache_b.get(CacheKind::Block, &key).await.unwrap().is_none());

        cache_b
            .insert(key.clone(), CachedEntry::with_block(&block))
            .await;

        assert_eq!(2, shared_cache.entry_count());
    }

    #[tokio::test]
    async fn test_cache_wrapper_flush_scope_only_affects_its_own_scope() {
        let recorder_a = MetricsRecorderHelper::noop();
        let recorder_b = MetricsRecorderHelper::noop();
        let system_clock = Arc::new(DefaultSystemClock::default());
        let shared_cache = Arc::new(TestCache::new());
        let cache_a = DbCacheWrapper::new(
            shared_cache.clone(),
            &recorder_a,
            system_clock.clone(),
            1,
            CacheOwner::Caller,
        );
        let cache_b = DbCacheWrapper::new(
            shared_cache.clone(),
            &recorder_b,
            system_clock,
            2,
            CacheOwner::Caller,
        );

        let mut builder = BlockBuilder::new_latest(4096);
        assert!(builder.add(RowEntry::new_value(b"k1", b"v1", 0)).unwrap());
        let block = Arc::new(builder.build().unwrap());
        let key = CachedKey::from((SST_ID, 4u64));

        cache_a
            .insert(key.clone(), CachedEntry::with_block(&block))
            .await;
        cache_b
            .insert(key.clone(), CachedEntry::with_block(&block))
            .await;
        assert_eq!(2, shared_cache.entry_count());

        cache_a.flush_to_disk().await.unwrap();

        assert!(cache_a.get(CacheKind::Block, &key).await.unwrap().is_none());
        assert!(cache_b.get(CacheKind::Block, &key).await.unwrap().is_some());
        assert_eq!(1, shared_cache.entry_count());
        assert_eq!(1, shared_cache.spilled_keys().len());
    }

    #[tokio::test]
    async fn test_split_cache_flush_scope_attempts_meta_cache_despite_block_cache_error() {
        let meta = Arc::new(TestCache::new());
        let split = SplitCache::new()
            .with_block_cache(Some(Arc::new(super::test_utils::FailingCache)))
            .with_meta_cache(Some(meta.clone()))
            .build();
        let key = CachedKey::from((SST_ID, 6u64));
        meta.insert(
            key.clone(),
            CachedEntry::with_sst_stats(Arc::new(crate::sst_stats::SstStats::default())),
        )
        .await;

        let result = split.flush_scope(0).await;

        assert!(result.is_err(), "block cache's error should surface");
        assert!(
            meta.spilled_keys().contains(&key),
            "meta cache's flush should still run despite the block cache's error"
        );
    }

    #[tokio::test]
    async fn test_cache_wrapper_recovers_same_scope_for_same_db_cache_id() {
        let recorder_1 = MetricsRecorderHelper::noop();
        let recorder_2 = MetricsRecorderHelper::noop();
        let system_clock = Arc::new(DefaultSystemClock::default());
        let shared_cache = Arc::new(TestCache::new());

        // given: a wrapper (simulating a `Db` reopen passed the same caller-supplied
        // db_cache_id) populates an entry...
        let first_open = DbCacheWrapper::new(
            shared_cache.clone(),
            &recorder_1,
            system_clock.clone(),
            1,
            CacheOwner::Caller,
        );
        let key = CachedKey::from((SST_ID, 5u64));
        let mut builder = BlockBuilder::new_latest(4096);
        assert!(builder.add(RowEntry::new_value(b"k1", b"v1", 0)).unwrap());
        let block = Arc::new(builder.build().unwrap());
        first_open
            .insert(key.clone(), CachedEntry::with_block(&block))
            .await;
        drop(first_open); // simulates `Db::close()`

        // when: a brand-new wrapper is constructed with the *same* db_cache_id...
        let reopened = DbCacheWrapper::new(
            shared_cache,
            &recorder_2,
            system_clock,
            1,
            CacheOwner::Caller,
        );

        // then: it recovers the same scope, so it sees the earlier instance's entry —
        // this is what lets a caller that reuses a db_cache_id across a `Db` reopen see
        // disk entries an earlier instance evacuated there before closing.
        assert!(
            reopened
                .get(CacheKind::Block, &key)
                .await
                .unwrap()
                .is_some(),
            "reopening with the same db_cache_id should recover the previous instance's entries"
        );
    }

    #[test]
    fn test_with_block_should_clamp_block() {
        // given:
        let mut builder = BlockBuilder::new_latest(4096);
        assert!(builder
            .add(RowEntry::new_value(b"key", b"value", 0))
            .unwrap());
        let block = builder.build().unwrap();

        // when:
        let entry = CachedEntry::with_block(&block);

        // then:
        let cached = entry.block().unwrap();
        assert_eq!(block.data, cached.data);
        assert_ne!(block.data.as_ptr(), cached.data.as_ptr());
    }

    #[test]
    fn test_with_filters_should_clamp_filters() {
        use crate::filter_policy::{Filter, FilterQuery};
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingFilter(Arc<AtomicUsize>);

        impl Filter for CountingFilter {
            fn might_match(&self, _: &FilterQuery) -> bool {
                true
            }

            fn encode(&self, _: &mut dyn bytes::BufMut) {}

            fn size(&self) -> usize {
                0
            }

            fn clamp_allocated_size(&self) -> Arc<dyn Filter> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Arc::new(Self(self.0.clone()))
            }
        }

        // given:
        let clamps = Arc::new(AtomicUsize::new(0));
        let named = NamedFilter {
            name: "test".to_string(),
            filter: Arc::new(CountingFilter(clamps.clone())),
        };

        // when:
        let _entry = CachedEntry::with_filters(&[named]);

        // then:
        assert_eq!(clamps.load(Ordering::Relaxed), 1);
    }

    type TestWrapper = DbCacheWrapper<SplitCache<TestCache, TestCache>>;

    #[fixture]
    fn cache() -> (TestWrapper, Arc<DefaultMetricsRecorder>) {
        let recorder = Arc::new(DefaultMetricsRecorder::new());
        let helper = MetricsRecorderHelper::new(recorder.clone(), MetricLevel::default());
        let cache = SplitCache::new()
            .with_block_cache(Some(Arc::new(TestCache::new())))
            .with_meta_cache(Some(Arc::new(TestCache::new())))
            .build();

        let wrapper = DbCacheWrapper::new(
            Arc::new(cache),
            &helper,
            Arc::new(DefaultSystemClock::default()),
            1,
            CacheOwner::Db,
        );
        (wrapper, recorder)
    }

    #[fixture]
    fn sst_format() -> SsTableFormat {
        SsTableFormat {
            block_size: 128,
            ..SsTableFormat::default()
        }
    }

    #[fixture]
    async fn sst(sst_format: SsTableFormat) -> EncodedSsTable {
        build_test_sst(&sst_format, 1).await
    }

    /// Canary for a [`DbCacheWrapper`] that does not own its cache. The `fetch` method must reach
    /// the inner cache's override, `flush_to_disk()` must flush the wrapper's scope, and
    /// `close()` must not reach the inner cache.
    #[tokio::test]
    async fn test_unowned_wrapper_suppresses_close_and_forwards_overrides() {
        use crate::db_cache::CacheLoader;
        use crate::format::block::Block;
        use std::sync::atomic::{AtomicBool, Ordering};

        fn build_block(key: &[u8]) -> Arc<Block> {
            let mut builder = BlockBuilder::new_latest(4096);
            assert!(builder.add(RowEntry::new_value(key, b"v", 0)).unwrap());
            Arc::new(builder.build().unwrap())
        }

        /// A cache whose `fetch` override always returns `marker` without running the
        /// loader (like foyer's dedup-aware fetches). If the trait's default fetch runs
        /// instead, the loader's entry comes back and the marker assertion fails.
        struct ProbeCache {
            close_called: AtomicBool,
            flush_scope_called: AtomicBool,
            marker: CachedEntry,
        }

        impl DbCache for ProbeCache {
            async fn get(
                &self,
                _kind: CacheKind,
                _: &CachedKey,
            ) -> Result<Option<CachedEntry>, crate::Error> {
                Ok(None)
            }
            async fn insert(&self, _: CachedKey, _: CachedEntry) {}
            async fn remove(&self, _: &CachedKey) {}
            fn entry_count(&self) -> u64 {
                0
            }
            async fn close(&self) -> Result<(), crate::Error> {
                self.close_called.store(true, Ordering::SeqCst);
                Ok(())
            }
            async fn flush_scope(&self, _: u64) -> Result<(), crate::Error> {
                self.flush_scope_called.store(true, Ordering::SeqCst);
                Ok(())
            }
            async fn fetch(
                &self,
                _kind: CacheKind,
                _: CachedKey,
                _: CacheLoader,
            ) -> Result<CacheFetch, crate::Error> {
                Ok(CacheFetch::hit(self.marker.clone()))
            }
        }

        let marker = CachedEntry::with_block(&build_block(b"marker"));
        let marker_block = marker.block().unwrap();
        let probe = Arc::new(ProbeCache {
            close_called: AtomicBool::new(false),
            flush_scope_called: AtomicBool::new(false),
            marker,
        });
        let unowned = DbCacheWrapper::new(
            probe.clone(),
            &MetricsRecorderHelper::noop(),
            Arc::new(DefaultSystemClock::default()),
            0,
            CacheOwner::Caller,
        );

        let loader = || -> CacheLoader {
            Box::new(|| Box::pin(async { Ok(CachedEntry::with_block(&build_block(b"loader"))) }))
        };
        let key = || CachedKey::from((SST_ID, 0u64));

        let fetched = [
            unowned
                .fetch(CacheKind::Block, key(), loader())
                .await
                .unwrap(),
            unowned
                .fetch(CacheKind::Index, key(), loader())
                .await
                .unwrap(),
            unowned
                .fetch(CacheKind::Filter, key(), loader())
                .await
                .unwrap(),
            unowned
                .fetch(CacheKind::Stats, key(), loader())
                .await
                .unwrap(),
        ];
        for entry in fetched {
            assert!(
                Arc::ptr_eq(&entry.entry.block().unwrap(), &marker_block),
                "fetch was not forwarded to the inner cache's override"
            );
        }

        unowned.close().await.unwrap();
        assert!(
            !probe.close_called.load(Ordering::SeqCst),
            "close() must not propagate to a cache slatedb does not own"
        );

        // The wrapper flushes only its own scope of the inner cache.
        unowned.flush_to_disk().await.unwrap();
        assert!(
            probe.flush_scope_called.load(Ordering::SeqCst),
            "flush_to_disk was not forwarded to the inner cache as flush_scope"
        );

        let owned = DbCacheWrapper::new(
            probe.clone(),
            &MetricsRecorderHelper::noop(),
            Arc::new(DefaultSystemClock::default()),
            0,
            CacheOwner::Db,
        );
        owned.close().await.unwrap();
        assert!(
            probe.close_called.load(Ordering::SeqCst),
            "close() must propagate to a cache slatedb owns"
        );
    }

    #[tokio::test]
    async fn test_cached_entry_kind() {
        let sst_format = SsTableFormat::default();
        let sst = build_test_sst(&sst_format, 1).await;
        let data = sst.remaining_as_bytes();
        let block = sst_format
            .read_block_raw(&sst.info, &sst.index, 0, &data)
            .await
            .unwrap();

        assert_eq!(CachedEntry::with_block(&block).kind(), CacheKind::Block);
        assert_eq!(
            CachedEntry::with_sst_index(Arc::clone(&sst.index)).kind(),
            CacheKind::Index
        );
        assert_eq!(
            CachedEntry::with_filters(&sst.filters).kind(),
            CacheKind::Filter
        );
        let encoded_filter = CachedEntry {
            item: super::CachedItem::EncodedFilters(Arc::from([super::EncodedCachedFilter {
                name: BloomFilterPolicy::NAME.to_string(),
                data: bytes::Bytes::new(),
            }])),
        };
        assert_eq!(encoded_filter.kind(), CacheKind::Filter);
        assert_eq!(
            CachedEntry::with_sst_stats(Arc::new(crate::sst_stats::SstStats::default())).kind(),
            CacheKind::Stats
        );
    }

    #[tokio::test]
    async fn test_db_cache_enum_hygiene() {
        // Shadow `Result` with a 1-arg alias to verify macro prelude hygiene.
        #[allow(dead_code)]
        type Result<T> = ::core::result::Result<T, ()>;

        // Inherent methods with incompatible signatures verify that `db_cache_enum!` uses UFCS
        // rather than dot-call method resolution.
        struct ShadowingCache(TestCache);

        #[allow(dead_code)]
        impl ShadowingCache {
            fn get(&self) {}
            fn insert(&self) {}
            fn remove(&self) {}
            fn entry_count(&self) {}
            fn close(&self) {}
            fn flush_scope(&self) {}
            fn fetch(&self) {}
        }

        impl DbCache for ShadowingCache {
            async fn get(
                &self,
                kind: CacheKind,
                key: &CachedKey,
            ) -> ::core::result::Result<Option<CachedEntry>, crate::Error> {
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
        }

        db_cache_enum! {
            enum HygieneCache {
                Plain(TestCache),
                /// Variant whose inherent methods shadow `DbCache` method names.
                Shadowing(ShadowingCache),
            }
        }

        let plain = Arc::new(HygieneCache::Plain(TestCache::new()));
        check_fetch_lookup_outcomes(plain, true).await;
        let shadowing = Arc::new(HygieneCache::Shadowing(ShadowingCache(TestCache::new())));
        check_fetch_lookup_outcomes(shadowing, true).await;
    }
}
