use crate::error::{Error, SlateDbError};
use crate::runtime;
use ::foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCacheBuilder, HybridCachePolicy,
};
use slatedb::db_cache::foyer_hybrid::FoyerHybridCache;
use slatedb::db_cache::{foyer, moka, CachedEntry, SplitCache};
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

/// The unit of disk space that Foyer allocates and evicts. It also limits the size of one entry.
const HYBRID_BLOCK_SIZE: usize = 16 * 1024 * 1024;
const DEFAULT_FLUSHERS: u64 = 1;
const DEFAULT_BUFFER_POOL_SIZE: u64 = 16 * 1024 * 1024;
/// Foyer panics if the buffer of a flusher is smaller than one page.
const MIN_FLUSHER_BUFFER_SIZE: usize = 4096;

/// Selects when a hybrid cache writes an entry to disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum FoyerWritePolicy {
    /// Write an entry when the memory tier evicts it, or when the cache shuts down. The shutdown
    /// writes the whole memory tier at once, and drops entries if the memory tier is larger than
    /// `buffer_pool_size`.
    OnEviction,
    /// Write an entry when the cache inserts it.
    OnInsertion,
}

impl From<FoyerWritePolicy> for HybridCachePolicy {
    fn from(value: FoyerWritePolicy) -> Self {
        match value {
            FoyerWritePolicy::OnEviction => HybridCachePolicy::WriteOnEviction,
            FoyerWritePolicy::OnInsertion => HybridCachePolicy::WriteOnInsertion,
        }
    }
}

/// Options for configuring a Foyer cache with a memory tier and a disk tier.
///
/// The cache drops entries without an error when they arrive faster than it can write them to
/// disk. To prevent this, increase `buffer_pool_size` and `flushers`.
#[derive(Clone, Debug, uniffi::Record)]
pub struct FoyerHybridCacheOptions {
    /// Directory of the disk tier. The cache creates it if necessary. It must not contain other
    /// files, and two open caches must not use the same directory.
    pub disk_path: String,
    /// Size of the memory tier in bytes.
    pub memory_capacity: u64,
    /// Size of the disk tier in bytes. The cache uses it in blocks of 16 MiB and keeps one file
    /// open for each block. The minimum is `2 * (flushers + 1)` blocks. The cache does not check
    /// that the volume has this much free space. To decrease the size, use an empty directory.
    pub disk_capacity: u64,
    /// When to write entries to disk.
    pub write_policy: FoyerWritePolicy,
    /// Number of concurrent disk writers. The default is 1.
    pub flushers: Option<u64>,
    /// Total size in bytes of the write buffers, which the flushers share equally. An entry must
    /// fit in the buffer of one flusher. The cache allocates two times this size. It must not
    /// be larger than half of `disk_capacity`. The default is 16 MiB.
    pub buffer_pool_size: Option<u64>,
}

fn to_usize(value: u64, field: &'static str) -> Result<usize, SlateDbError> {
    usize::try_from(value).map_err(|_| SlateDbError::ValueTooLargeForUsize { field })
}

/// Database cache used to store blocks in memory, and optionally on local disk.
#[derive(uniffi::Object)]
pub struct DbCache {
    pub(crate) inner: Arc<dyn slatedb::db_cache::DbCache>,
}

#[uniffi::export]
impl DbCache {
    /// Creates a new Foyer based DB cache.
    #[uniffi::constructor]
    pub fn new_foyer_cache(options: FoyerCacheOptions) -> Result<Arc<Self>, Error> {
        Ok(Arc::new(Self {
            inner: Arc::new(foyer::FoyerCache::new_with_opts(options.into())),
        }))
    }

    /// Creates a new Moka based DB cache.
    #[uniffi::constructor]
    pub fn new_moka_cache(options: MokaCacheOptions) -> Result<Arc<Self>, Error> {
        Ok(Arc::new(Self {
            inner: Arc::new(moka::MokaCache::new_with_opts(options.into())),
        }))
    }

    /// Creates a new split cache with separate block and metadata capacities.
    #[uniffi::constructor]
    pub fn new_split_cache(
        block_cache: Arc<Self>,
        meta_cache: Arc<Self>,
    ) -> Result<Arc<Self>, Error> {
        let inner = Arc::new(
            SplitCache::new()
                .with_block_cache(Some(block_cache.inner.clone()))
                .with_meta_cache(Some(meta_cache.inner.clone()))
                .build(),
        ) as Arc<dyn slatedb::db_cache::DbCache>;
        Ok(Arc::new(Self { inner }))
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl DbCache {
    /// Creates a new Foyer based DB cache with a memory tier and a disk tier. Loads the entries
    /// that an earlier cache left in `disk_path`.
    ///
    /// Call `shutdown` to keep the entries of the memory tier for the next cache.
    #[uniffi::constructor]
    pub async fn new_foyer_hybrid_cache(
        options: FoyerHybridCacheOptions,
    ) -> Result<Arc<Self>, Error> {
        let memory_capacity = to_usize(options.memory_capacity, "memory_capacity")?;
        let disk_capacity = to_usize(options.disk_capacity, "disk_capacity")?;
        let flushers = to_usize(options.flushers.unwrap_or(DEFAULT_FLUSHERS), "flushers")?;
        let buffer_pool_size = options.buffer_pool_size.unwrap_or(DEFAULT_BUFFER_POOL_SIZE);
        let buffer_pool_size = to_usize(buffer_pool_size, "buffer_pool_size")?;

        if options.disk_path.is_empty() {
            return Err(invalid("disk_path cannot be empty".to_owned()));
        }
        if flushers == 0 {
            return Err(invalid("flushers must be greater than zero".to_owned()));
        }
        // Foyer warns that the disk tier is too small below this number of blocks.
        if disk_capacity / HYBRID_BLOCK_SIZE < flushers.saturating_add(1).saturating_mul(2) {
            return Err(invalid(format!(
                "disk_capacity must be at least {HYBRID_BLOCK_SIZE} * 2 * (flushers + 1) bytes"
            )));
        }
        // Foyer allocates the buffers immediately, and a failed allocation aborts the process.
        if buffer_pool_size > disk_capacity / 2 {
            return Err(invalid(
                "buffer_pool_size must not be larger than half of disk_capacity".to_owned(),
            ));
        }
        if buffer_pool_size / flushers < MIN_FLUSHER_BUFFER_SIZE {
            return Err(invalid(format!(
                "buffer_pool_size must be at least {MIN_FLUSHER_BUFFER_SIZE} * flushers bytes"
            )));
        }

        // Foyer panics if it cannot create the directory.
        std::fs::create_dir_all(&options.disk_path).map_err(hybrid_build_error)?;
        // Foyer waits forever for a clean block if old data fills all the blocks that it opens.
        let existing_blocks = std::fs::read_dir(&options.disk_path)
            .map_err(hybrid_build_error)?
            .filter_map(Result::ok)
            .filter(|entry| entry.path().is_file())
            .count();
        if existing_blocks > disk_capacity / HYBRID_BLOCK_SIZE {
            return Err(invalid(
                "disk_path has more blocks than disk_capacity allows, use an empty directory"
                    .to_owned(),
            ));
        }
        let device = FsDeviceBuilder::new(options.disk_path)
            .with_capacity(disk_capacity)
            .build()
            .map_err(hybrid_build_error)?;
        let build = HybridCacheBuilder::new()
            .with_name("slatedb_block_cache")
            .with_policy(options.write_policy.into())
            .memory(memory_capacity)
            .with_weighter(|_, v: &CachedEntry| v.size())
            .storage()
            .with_engine_config(
                BlockEngineConfig::new(device)
                    .with_block_size(HYBRID_BLOCK_SIZE)
                    .with_flushers(flushers)
                    .with_buffer_pool_size(buffer_pool_size)
                    .with_submit_queue_size_threshold(buffer_pool_size.saturating_mul(2)),
            )
            .build();
        // Foyer runs its disk tasks on the runtime that builds the cache. See `runtime`.
        let cache = runtime::enter(build).await.map_err(hybrid_build_error)?;
        Ok(Arc::new(Self {
            inner: Arc::new(FoyerHybridCache::new_with_cache(cache)),
        }))
    }

    // `shutdown` because `close` is reserved by uniffi for the destructor.
    /// Closes the cache. A hybrid cache first writes its memory tier to disk.
    ///
    /// `Db` and `DbReader` do not close a cache that you give to their builders. Shut down each
    /// `Db` and `DbReader` that uses the cache before you call this method.
    #[uniffi::method(name = "shutdown")]
    pub async fn close(&self) -> Result<(), Error> {
        self.inner.close().await.map_err(Into::into)
    }
}

fn invalid(message: String) -> Error {
    Error::Invalid { message }
}

fn hybrid_build_error(error: impl std::fmt::Display) -> Error {
    Error::Unavailable {
        message: format!("failed to open the hybrid cache: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use object_store::{
        memory::InMemory, path::Path as ObjectPath, ObjectStore as _, ObjectStoreExt,
    };

    use super::*;
    use crate::config::{FlushOptions, FlushType};
    use crate::{Db, DbBuilder, ObjectStore};

    fn options(disk_path: &Path) -> FoyerHybridCacheOptions {
        FoyerHybridCacheOptions {
            disk_path: disk_path.display().to_string(),
            memory_capacity: 8 * 1024 * 1024,
            disk_capacity: 4 * HYBRID_BLOCK_SIZE as u64,
            write_policy: FoyerWritePolicy::OnEviction,
            flushers: None,
            buffer_pool_size: None,
        }
    }

    async fn open_db(remote: &Arc<InMemory>, cache: &Arc<DbCache>) -> Arc<Db> {
        let store = Arc::new(ObjectStore {
            inner: remote.clone(),
        });
        let builder = DbBuilder::new("db".to_owned(), store);
        builder.with_db_cache(cache.clone(), 1).unwrap();
        builder.build().await.unwrap()
    }

    async fn assert_reads_survive_reopen(write_policy: FoyerWritePolicy) {
        let dir = tempfile::tempdir().unwrap();
        let options = FoyerHybridCacheOptions {
            write_policy,
            ..options(dir.path())
        };
        let remote = Arc::new(InMemory::new());

        let cache = DbCache::new_foyer_hybrid_cache(options.clone())
            .await
            .unwrap();
        let db = open_db(&remote, &cache).await;
        db.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
        assert_eq!(db.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        db.close().await.unwrap();
        cache.close().await.unwrap();

        // Without the remote SSTs, only the disk tier can serve the read.
        let compacted = ObjectPath::from("db/compacted");
        let ssts = remote.list_with_delimiter(Some(&compacted)).await.unwrap();
        assert!(!ssts.objects.is_empty());
        for sst in ssts.objects {
            remote.delete(&sst.location).await.unwrap();
        }

        let cache = DbCache::new_foyer_hybrid_cache(options).await.unwrap();
        let db = open_db(&remote, &cache).await;
        assert_eq!(db.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        db.close().await.unwrap();
        cache.close().await.unwrap();
    }

    #[tokio::test]
    async fn hybrid_cache_serves_reads_from_disk_after_reopen() {
        assert_reads_survive_reopen(FoyerWritePolicy::OnEviction).await;
        assert_reads_survive_reopen(FoyerWritePolicy::OnInsertion).await;
    }

    #[tokio::test]
    async fn hybrid_cache_rejects_invalid_options() {
        let dir = tempfile::tempdir().unwrap();
        let valid = options(dir.path());
        let invalid = [
            FoyerHybridCacheOptions {
                flushers: Some(0),
                ..valid.clone()
            },
            FoyerHybridCacheOptions {
                disk_capacity: valid.disk_capacity - 1,
                ..valid.clone()
            },
            FoyerHybridCacheOptions {
                flushers: Some(2),
                ..valid.clone()
            },
            FoyerHybridCacheOptions {
                disk_path: String::new(),
                ..valid.clone()
            },
            FoyerHybridCacheOptions {
                buffer_pool_size: Some(valid.disk_capacity / 2 + 1),
                ..valid.clone()
            },
            FoyerHybridCacheOptions {
                buffer_pool_size: Some(MIN_FLUSHER_BUFFER_SIZE as u64 - 1),
                ..valid
            },
        ];
        for options in invalid {
            let error = DbCache::new_foyer_hybrid_cache(options.clone())
                .await
                .err()
                .unwrap();
            assert!(
                matches!(error, Error::Invalid { .. }),
                "{options:?}: {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn hybrid_cache_reports_unusable_directory() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let error = DbCache::new_foyer_hybrid_cache(options(&file.path().join("cache")))
            .await
            .err()
            .unwrap();
        assert!(matches!(error, Error::Unavailable { .. }), "{error:?}");
    }

    #[test]
    fn write_policy_maps_to_foyer_policy() {
        assert_eq!(
            HybridCachePolicy::from(FoyerWritePolicy::OnEviction),
            HybridCachePolicy::WriteOnEviction
        );
        assert_eq!(
            HybridCachePolicy::from(FoyerWritePolicy::OnInsertion),
            HybridCachePolicy::WriteOnInsertion
        );
    }

    #[tokio::test]
    async fn hybrid_cache_rejects_smaller_disk_for_existing_directory() {
        let dir = tempfile::tempdir().unwrap();
        // A mounted volume can contain directories such as `lost+found`.
        std::fs::create_dir(dir.path().join("lost+found")).unwrap();
        let small = options(dir.path());
        let large = FoyerHybridCacheOptions {
            disk_capacity: small.disk_capacity + HYBRID_BLOCK_SIZE as u64,
            ..small.clone()
        };
        for valid in [small.clone(), small.clone(), large] {
            let cache = DbCache::new_foyer_hybrid_cache(valid).await.unwrap();
            cache.close().await.unwrap();
        }

        let error = DbCache::new_foyer_hybrid_cache(small).await.err().unwrap();
        assert!(matches!(error, Error::Invalid { .. }), "{error:?}");
    }
}
