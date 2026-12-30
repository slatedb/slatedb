use std::sync::Arc;

use crate::admin::Admin;
use crate::block_transformer::{adapt_block_transformer, BlockTransformer};
use crate::clock::SystemClock;
use crate::config::{ReaderMode, ReaderOptions, SstBlockSize};
use crate::db::Db;
use crate::db_cache::DbCache;
use crate::db_reader::DbReader;
use crate::error::{Error, SlateDbError};
use crate::filter_policy::{
    adapt_prefix_extractor, collect_filter_policies, FilterPolicy, PrefixExtractor,
};
use crate::merge_operator::{adapt_merge_operator, MergeOperator};
use crate::metrics::adapt_metrics_recorder;
use crate::object_store::ObjectStore;
use crate::runtime;
use crate::settings::Settings;
use crate::types::{BlockCachePolicy, CloneSourceSpec, KeyRange};
use crate::MetricsRecorder;
use crate::{core_db_builder, core_db_reader_builder, CoreDbBuilder, CoreDbReaderBuilder};
use parking_lot::Mutex;

/// Builder for opening a writable [`crate::Db`].
///
/// Builders are single-use: calling [`DbBuilder::build`] consumes the builder.
#[derive(uniffi::Object)]
pub struct DbBuilder {
    builder: Mutex<Option<CoreDbBuilder>>,
}

impl DbBuilder {
    fn update_builder(
        &self,
        update: impl FnOnce(CoreDbBuilder) -> CoreDbBuilder,
    ) -> Result<(), SlateDbError> {
        let mut guard = self.builder.lock();
        let builder = guard.take().ok_or(SlateDbError::BuilderConsumed)?;
        *guard = Some(update(builder));
        Ok(())
    }

    fn take_builder(&self) -> Result<CoreDbBuilder, SlateDbError> {
        let mut guard = self.builder.lock();
        guard.take().ok_or(SlateDbError::BuilderConsumed)
    }
}

#[uniffi::export]
impl DbBuilder {
    /// Creates a new database builder for `path` in `object_store`.
    #[uniffi::constructor]
    pub fn new(path: String, object_store: Arc<ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            builder: Mutex::new(Some(core_db_builder(path, object_store.inner.clone()))),
        })
    }

    /// Applies a [`crate::Settings`] object to the builder.
    pub fn with_settings(&self, settings: Arc<Settings>) -> Result<(), Error> {
        let settings = settings.inner();
        self.update_builder(|builder| builder.with_settings(settings))
            .map_err(Into::into)
    }

    /// Uses a separate object store for WAL files.
    pub fn with_wal_object_store(&self, wal_object_store: Arc<ObjectStore>) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_wal_object_store(wal_object_store.inner.clone()))
            .map_err(Into::into)
    }

    /// Disables the SST block and metadata cache.
    pub fn with_db_cache_disabled(&self) -> Result<(), Error> {
        self.update_builder(CoreDbBuilder::with_db_cache_disabled)
            .map_err(Into::into)
    }

    /// Sets DB cache. `db_cache_id` isolates this database's entries from any other
    /// `Db`/`DbReader` sharing the same cache; the caller is responsible for its
    /// uniqueness and stability across reopens.
    pub fn with_db_cache(&self, db_cache: Arc<DbCache>, db_cache_id: u64) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_db_cache(db_cache, db_cache_id))
            .map_err(Into::into)
    }

    /// Sets separate caches for data blocks and SST metadata. Omit either cache to disable
    /// caching for that entry kind. See `with_db_cache` for `db_cache_id`.
    pub fn with_db_caches(
        &self,
        block_cache: Option<Arc<DbCache>>,
        meta_cache: Option<Arc<DbCache>>,
        db_cache_id: u64,
    ) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_db_caches(block_cache, meta_cache, db_cache_id))
            .map_err(Into::into)
    }

    /// Reads wall time from `clock` instead of the process clock. Every timer
    /// follows it: TTL expiry, flush and poll ticks, the object-store retry
    /// backoff and the flush timeout. On a frozen mock those wait until the
    /// test advances the clock.
    pub fn with_system_clock(&self, clock: Arc<SystemClock>) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_system_clock(clock.inner()))
            .map_err(Into::into)
    }

    /// What the block cache keeps of the SSTs this database writes, on a
    /// memtable flush and on a compaction's output.
    pub fn with_block_cache_policy(&self, policy: BlockCachePolicy) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_block_cache_policy(policy.into_core()))
            .map_err(Into::into)
    }

    /// Transforms every SST block this database writes and reads, for
    /// encryption at rest. A `DbReaderBuilder` of the database must carry the
    /// same transform. The bindings run no standalone compactor or compaction
    /// worker, so only this writer's embedded compactor rewrites the blocks;
    /// `SlateDbWalReader` takes no transform, so it cannot read this
    /// database's WAL.
    pub fn with_block_transformer(
        &self,
        transformer: Arc<dyn BlockTransformer>,
    ) -> Result<(), Error> {
        self.update_builder(|builder| {
            builder.with_block_transformer(adapt_block_transformer(transformer))
        })
        .map_err(Into::into)
    }

    /// Sets the seed used for SlateDB's internal random number generation.
    pub fn with_seed(&self, seed: u64) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_seed(seed))
            .map_err(Into::into)
    }

    /// Sets the SSTable block size used for newly written tables.
    pub fn with_sst_block_size(&self, sst_block_size: SstBlockSize) -> Result<(), Error> {
        let sst_block_size = sst_block_size.into();
        self.update_builder(|builder| builder.with_sst_block_size(sst_block_size))
            .map_err(Into::into)
    }

    /// Installs an application-defined merge operator.
    pub fn with_merge_operator(&self, merge_operator: Arc<dyn MergeOperator>) -> Result<(), Error> {
        self.update_builder(|builder| {
            builder.with_merge_operator(adapt_merge_operator(merge_operator))
        })
        .map_err(Into::into)
    }

    /// Installs an application-defined metrics recorder.
    pub fn with_metrics_recorder(
        &self,
        metrics_recorder: Arc<dyn MetricsRecorder>,
    ) -> Result<(), Error> {
        self.update_builder(|builder| {
            builder.with_metrics_recorder(adapt_metrics_recorder(metrics_recorder))
        })
        .map_err(Into::into)
    }

    /// Sets the filter policies used for SST filter construction and evaluation.
    ///
    /// Pass an empty vec to disable filters entirely. When unset, the default
    /// is a single bloom filter with 10 bits per key.
    pub fn with_filter_policies(&self, policies: Vec<Arc<FilterPolicy>>) -> Result<(), Error> {
        let policies = collect_filter_policies(policies);
        self.update_builder(|builder| builder.with_filter_policies(policies))
            .map_err(Into::into)
    }

    /// Sets the segment extractor (RFC-0024). When configured, every write is
    /// routed through the extractor and the database tracks per-segment LSM
    /// state. The extractor must be configured at database creation time and
    /// remain configured thereafter. Its name must remain stable; its
    /// implementation may evolve only if it preserves routing for all existing
    /// key schemas and keeps segment prefixes across schema versions an
    /// antichain (no prefix may be a proper prefix of another).
    pub fn with_segment_extractor(&self, extractor: Arc<dyn PrefixExtractor>) -> Result<(), Error> {
        self.update_builder(|builder| {
            builder.with_segment_extractor(adapt_prefix_extractor(extractor))
        })
        .map_err(Into::into)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl DbBuilder {
    /// Opens the database and consumes this builder.
    pub async fn build(&self) -> Result<Arc<Db>, Error> {
        let builder = self.take_builder()?;
        let db = runtime::enter(async move { builder.build().await.map_err(Error::from) }).await?;
        Ok(Arc::new(Db::new(db)))
    }
}

/// Builder for opening a read-only [`crate::DbReader`].
///
/// Builders are single-use: calling [`DbReaderBuilder::build`] consumes the builder.
#[derive(uniffi::Object)]
pub struct DbReaderBuilder {
    builder: Mutex<Option<CoreDbReaderBuilder>>,
}

impl DbReaderBuilder {
    fn update_builder(
        &self,
        update: impl FnOnce(CoreDbReaderBuilder) -> CoreDbReaderBuilder,
    ) -> Result<(), SlateDbError> {
        let mut guard = self.builder.lock();
        let builder = guard.take().ok_or(SlateDbError::BuilderConsumed)?;
        *guard = Some(update(builder));
        Ok(())
    }

    fn take_builder(&self) -> Result<CoreDbReaderBuilder, SlateDbError> {
        let mut guard = self.builder.lock();
        guard.take().ok_or(SlateDbError::BuilderConsumed)
    }
}

#[uniffi::export]
impl DbReaderBuilder {
    /// Creates a new reader builder for `path` in `object_store`.
    #[uniffi::constructor]
    pub fn new(path: String, object_store: Arc<ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            builder: Mutex::new(Some(core_db_reader_builder(
                path,
                object_store.inner.clone(),
            ))),
        })
    }

    /// Sets how the reader chooses and refreshes database state.
    pub fn with_reader_mode(&self, mode: ReaderMode) -> Result<(), Error> {
        let mode = mode.try_into()?;
        self.update_builder(|builder| builder.with_reader_mode(mode))
            .map_err(Into::into)
    }

    /// Uses a separate object store for WAL files.
    pub fn with_wal_object_store(&self, wal_object_store: Arc<ObjectStore>) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_wal_object_store(wal_object_store.inner.clone()))
            .map_err(Into::into)
    }

    /// Disables the SST block and metadata cache.
    pub fn with_db_cache_disabled(&self) -> Result<(), Error> {
        self.update_builder(CoreDbReaderBuilder::with_db_cache_disabled)
            .map_err(Into::into)
    }

    /// Sets DB cache. `db_cache_id` isolates this reader's entries from any other
    /// `Db`/`DbReader` sharing the same cache; the caller is responsible for its
    /// uniqueness and stability across reopens.
    pub fn with_db_cache(&self, db_cache: Arc<DbCache>, db_cache_id: u64) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_db_cache(db_cache, db_cache_id))
            .map_err(Into::into)
    }

    /// Sets separate caches for data blocks and SST metadata. Omit either cache to disable
    /// caching for that entry kind. See `with_db_cache` for `db_cache_id`.
    pub fn with_db_caches(
        &self,
        block_cache: Option<Arc<DbCache>>,
        meta_cache: Option<Arc<DbCache>>,
        db_cache_id: u64,
    ) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_db_caches(block_cache, meta_cache, db_cache_id))
            .map_err(Into::into)
    }

    /// Reads wall time from `clock` instead of the process clock. Every timer
    /// follows it: checkpoint lifetimes, manifest polls, TTL visibility and
    /// the object-store retry backoff. On a frozen mock those wait until the
    /// test advances the clock.
    pub fn with_system_clock(&self, clock: Arc<SystemClock>) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_system_clock(clock.inner()))
            .map_err(Into::into)
    }

    /// Decodes every SST block this reader fetches with the transform the
    /// database's writer encodes with.
    pub fn with_block_transformer(
        &self,
        transformer: Arc<dyn BlockTransformer>,
    ) -> Result<(), Error> {
        self.update_builder(|builder| {
            builder.with_block_transformer(adapt_block_transformer(transformer))
        })
        .map_err(Into::into)
    }

    /// Installs an application-defined merge operator used while reading merge rows.
    pub fn with_merge_operator(&self, merge_operator: Arc<dyn MergeOperator>) -> Result<(), Error> {
        self.update_builder(|builder| {
            builder.with_merge_operator(adapt_merge_operator(merge_operator))
        })
        .map_err(Into::into)
    }

    /// Applies custom reader options.
    pub fn with_options(&self, options: ReaderOptions) -> Result<(), Error> {
        let options: slatedb::config::DbReaderOptions = options.into();
        self.update_builder(|builder| builder.with_options(options))
            .map_err(Into::into)
    }

    /// Installs an application-defined metrics recorder.
    pub fn with_metrics_recorder(
        &self,
        metrics_recorder: Arc<dyn MetricsRecorder>,
    ) -> Result<(), Error> {
        self.update_builder(|builder| {
            builder.with_metrics_recorder(adapt_metrics_recorder(metrics_recorder))
        })
        .map_err(Into::into)
    }

    /// Sets the filter policies used when decoding SST filter blocks.
    ///
    /// Must match (or be a superset of) the writer's policies so SST filter
    /// sub-blocks can be decoded; unrecognized policy names are silently
    /// skipped. Defaults to a single bloom filter with 10 bits per key.
    pub fn with_filter_policies(&self, policies: Vec<Arc<FilterPolicy>>) -> Result<(), Error> {
        let policies = collect_filter_policies(policies);
        self.update_builder(|builder| builder.with_filter_policies(policies))
            .map_err(Into::into)
    }

    /// Sets the segment extractor (RFC-0024). A reader opening a segmented
    /// database must configure an extractor matching the one the database
    /// was created with.
    pub fn with_segment_extractor(&self, extractor: Arc<dyn PrefixExtractor>) -> Result<(), Error> {
        self.update_builder(|builder| {
            builder.with_segment_extractor(adapt_prefix_extractor(extractor))
        })
        .map_err(Into::into)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl DbReaderBuilder {
    /// Opens the reader and consumes this builder.
    pub async fn build(&self) -> Result<Arc<DbReader>, Error> {
        let builder = self.take_builder()?;
        let reader =
            runtime::enter(async move { builder.build().await.map_err(Error::from) }).await?;
        Ok(Arc::new(DbReader::new(reader)))
    }
}

/// Builder for opening an administrative [`crate::Admin`] handle.
///
/// Builders are single-use: calling [`AdminBuilder::build`] consumes the builder.
#[derive(uniffi::Object)]
pub struct AdminBuilder {
    builder: Mutex<Option<slatedb::admin::AdminBuilder<String>>>,
}

impl AdminBuilder {
    fn update_builder(
        &self,
        update: impl FnOnce(
            slatedb::admin::AdminBuilder<String>,
        ) -> slatedb::admin::AdminBuilder<String>,
    ) -> Result<(), SlateDbError> {
        let mut guard = self.builder.lock();
        let builder = guard.take().ok_or(SlateDbError::BuilderConsumed)?;
        *guard = Some(update(builder));
        Ok(())
    }

    fn take_builder(&self) -> Result<slatedb::admin::AdminBuilder<String>, SlateDbError> {
        let mut guard = self.builder.lock();
        guard.take().ok_or(SlateDbError::BuilderConsumed)
    }
}

#[uniffi::export]
impl AdminBuilder {
    /// Creates a new admin builder for `path` in `object_store`.
    #[uniffi::constructor]
    pub fn new(path: String, object_store: Arc<ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            builder: Mutex::new(Some(slatedb::admin::Admin::builder(
                path,
                object_store.inner.clone(),
            ))),
        })
    }

    /// Uses a separate object store for WAL-backed administrative operations.
    pub fn with_wal_object_store(&self, wal_object_store: Arc<ObjectStore>) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_wal_object_store(wal_object_store.inner.clone()))
            .map_err(Into::into)
    }

    /// Sets the seed used for SlateDB's internal random number generation.
    pub fn with_seed(&self, seed: u64) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_seed(seed))
            .map_err(Into::into)
    }

    /// Reads wall time from `clock` instead of the process clock. Every timer
    /// follows it: checkpoint expiry, garbage collector and compactor schedule
    /// ticks and the object-store retry backoff. On a frozen mock those wait
    /// until the test advances the clock.
    pub fn with_system_clock(&self, clock: Arc<SystemClock>) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_system_clock(clock.inner()))
            .map_err(Into::into)
    }

    /// Builds the admin handle and consumes this builder.
    pub fn build(&self) -> Result<Arc<Admin>, Error> {
        let builder = self.take_builder()?;
        let admin = builder.build();
        Ok(Arc::new(Admin {
            inner: Arc::new(admin),
        }))
    }
}

#[derive(uniffi::Object)]
pub struct CloneBuilder {
    builder: Mutex<Option<slatedb::admin::CloneBuilder>>,
}

impl CloneBuilder {
    pub(crate) fn new(inner: slatedb::admin::CloneBuilder) -> Arc<Self> {
        Arc::new(Self {
            builder: Mutex::new(Some(inner)),
        })
    }

    fn update_builder(
        &self,
        update: impl FnOnce(slatedb::admin::CloneBuilder) -> slatedb::admin::CloneBuilder,
    ) -> Result<(), Error> {
        let mut guard = self.builder.lock();
        let builder = guard.take().ok_or(SlateDbError::BuilderConsumed)?;
        *guard = Some(update(builder));
        Ok(())
    }

    fn take_builder(&self) -> Result<slatedb::admin::CloneBuilder, SlateDbError> {
        let mut guard = self.builder.lock();
        guard.take().ok_or(SlateDbError::BuilderConsumed)
    }
}

#[uniffi::export]
impl CloneBuilder {
    pub fn with_clone_path(&self, clone_path: String) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_clone_path(clone_path.into()))
    }

    pub fn with_source(&self, source: CloneSourceSpec) -> Result<(), Error> {
        let slatedb_source = source.try_into()?;
        self.update_builder(|builder| builder.with_source(slatedb_source))
    }

    pub fn with_object_store(&self, object_store: Arc<ObjectStore>) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_object_store(object_store.inner.clone()))
    }

    pub fn with_wal_object_store(&self, wal_object_store: Arc<ObjectStore>) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_wal_object_store(wal_object_store.inner.clone()))
    }

    pub fn with_projection_range(&self, projection_range: Option<KeyRange>) -> Result<(), Error> {
        let projection_range_bounds = projection_range
            .map(|key_range| key_range.into_range_bounds())
            .transpose()?;
        self.update_builder(|builder| builder.with_projection_range(projection_range_bounds))
    }

    pub fn with_seed(&self, seed: u64) -> Result<(), Error> {
        self.update_builder(|builder| builder.with_seed(seed))
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl CloneBuilder {
    /// Runs the clone operation and consumes this builder.
    pub async fn build(&self) -> Result<(), Error> {
        let builder = self.take_builder()?;
        builder.build().await.map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block_transformer::tests::Flip;
    use crate::config::{FlushOptions, FlushType, ReaderMode};
    use std::time::Duration;

    #[tokio::test]
    async fn writes_are_stamped_by_the_installed_clock() {
        let object_store = Arc::new(ObjectStore {
            inner: Arc::new(object_store::memory::InMemory::new()),
        });
        let clock = SystemClock::mock(1_000_000).unwrap();
        let builder = DbBuilder::new("clocked".to_owned(), object_store);
        builder.with_system_clock(clock.clone()).unwrap();
        let db = builder.build().await.unwrap();
        let first = db.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
        assert_eq!(first.create_ts(), 1_000_000);
        tokio::time::sleep(Duration::from_millis(5)).await;
        let second = db.put(b"k".to_vec(), b"w".to_vec()).await.unwrap();
        assert_eq!(second.create_ts(), 1_000_000);
        clock.advance(500).await.unwrap();
        let third = db.put(b"k".to_vec(), b"x".to_vec()).await.unwrap();
        assert_eq!(third.create_ts(), 1_000_500);
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn blocks_written_through_a_transform_read_back_only_through_it() {
        let object_store = Arc::new(ObjectStore {
            inner: Arc::new(object_store::memory::InMemory::new()),
        });
        let builder = DbBuilder::new("transformed".to_owned(), object_store.clone());
        builder.with_block_transformer(Arc::new(Flip)).unwrap();
        let db = builder.build().await.unwrap();
        db.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
        assert_eq!(db.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));

        // A reader without the transform fails at its WAL replay or at its
        // first block read; either way it reads nothing.
        let plain = DbReaderBuilder::new("transformed".to_owned(), object_store.clone());
        plain.with_reader_mode(ReaderMode::FollowLatest).unwrap();
        match plain.build().await {
            Err(error) => assert!(matches!(error, Error::Data { .. }), "{error:?}"),
            Ok(plain) => {
                assert!(
                    plain.get(b"k".to_vec()).await.is_err(),
                    "a reader without the transform read a transformed block"
                );
                plain.close().await.unwrap();
            }
        }

        let flipped = DbReaderBuilder::new("transformed".to_owned(), object_store);
        flipped.with_reader_mode(ReaderMode::FollowLatest).unwrap();
        flipped.with_block_transformer(Arc::new(Flip)).unwrap();
        let flipped = flipped.build().await.unwrap();
        assert_eq!(
            flipped.get(b"k".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        flipped.close().await.unwrap();
        db.close().await.unwrap();
    }
}
