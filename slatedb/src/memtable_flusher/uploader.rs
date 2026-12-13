//! Parallel L0 flush SST uploader.
//!
//! The uploader is intentionally narrow in scope:
//! - build an SST from an immutable memtable
//! - upload the SST to object storage
//! - report successful completion
//!
//! It does not own:
//! - manifest mutation
//! - checkpoint creation
//! - flush waiter bookkeeping
//! - timeout enforcement

use super::tracker::TrackerMessage;
use crate::db::DbInner;
use crate::db_cache::DbCache;
#[cfg(test)]
use crate::db_state::SsTableHandle;
use crate::db_status::ClosedResultWriter;
use crate::dispatcher::{MessageHandler, MessageHandlerExecutor};
use crate::error::SlateDBError;
use crate::flush::{should_retry_upload_error, SegmentedSstHandle};
use crate::mem_table::ImmutableMemtable;
use crate::retrying_object_store::MAX_RETRY_DELAY;
use crate::utils::SafeSender;
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::StreamExt;
use log::{info, warn};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use ulid::Ulid;

const UPLOADER_TASK_NAME: &str = "l0_sst_uploader";

/// One immutable-memtable upload request submitted to the uploader. Physical
/// SST ids are allocated at dispatch (in sequence order) and carried here, so
/// the parallel upload workers never mint ids out of publish order (RFC-0029).
pub(crate) struct UploadJob {
    /// Immutable memtable to build into one or more SSTs.
    pub(crate) imm_memtable: Arc<ImmutableMemtable>,
    /// Pre-allocated physical SST id per segment prefix. A segment that
    /// retention prunes to empty simply leaves its id unused.
    pub(crate) segment_sst_ids: BTreeMap<Bytes, Ulid>,
}

impl std::fmt::Debug for UploadJob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UploadJob").finish()
    }
}

impl UploadJob {
    /// Creates a new upload job with pre-allocated segment SST ids.
    pub(crate) fn new(
        imm_memtable: Arc<ImmutableMemtable>,
        segment_sst_ids: BTreeMap<Bytes, Ulid>,
    ) -> Self {
        Self {
            imm_memtable,
            segment_sst_ids,
        }
    }
}

#[derive(Clone)]
/// Result of a successfully uploaded immutable memtable. A flush produces
/// one [`SegmentedSstHandle`] per segment that received at least one
/// post-retention entry. Without an extractor configured every flush yields
/// at most a single handle with empty prefix; with an extractor it yields
/// one handle per touched segment. The Vec is empty when retention prunes
/// every entry — per-memtable progress in the manifest still advances.
pub(crate) struct UploadedMemtable {
    /// Same immutable memtable that was uploaded.
    pub(crate) imm_memtable: Arc<ImmutableMemtable>,
    /// Per-segment uploaded SSTs, sorted ascending by `prefix`. May be
    /// empty when retention pruned every entry in the memtable.
    pub(crate) segments: Vec<SegmentedSstHandle>,
    /// Lowest sequence number present in the immutable memtable.
    pub(crate) first_seq: u64,
    /// Highest sequence number present in the immutable memtable.
    pub(crate) last_seq: u64,
}

impl UploadedMemtable {
    #[cfg(test)]
    pub(crate) fn new(
        imm_memtable: Arc<ImmutableMemtable>,
        sst_handle: SsTableHandle,
        first_seq: u64,
        last_seq: u64,
    ) -> Self {
        assert!(first_seq <= last_seq);
        Self {
            imm_memtable,
            segments: vec![SegmentedSstHandle {
                prefix: Bytes::new(),
                sst_handle,
                encoded_bytes: 0,
            }],
            first_seq,
            last_seq,
        }
    }
}

/// Wrapper around the upload job channel. Owns the tx channel and registers
/// workers with the executor on [`start`](Self::start).
#[derive(Clone)]
pub(crate) struct Uploader {
    jobs_tx: SafeSender<UploadJob>,
}

impl Uploader {
    pub(crate) fn start<C: DbCache>(
        db: Arc<DbInner<C>>,
        closed_result: &dyn ClosedResultWriter,
        tracker_tx: SafeSender<TrackerMessage>,
        executor: &MessageHandlerExecutor,
        tokio_handle: &Handle,
    ) -> Result<Self, SlateDBError> {
        let (jobs_tx, jobs_rx) = SafeSender::unbounded_channel(closed_result.result_reader());
        let uploader = Uploader { jobs_tx };
        let handlers = Self::build_handlers(db, tracker_tx);
        executor.add_handlers(
            UPLOADER_TASK_NAME.to_string(),
            handlers,
            jobs_rx,
            tokio_handle,
        )?;
        Ok(uploader)
    }

    pub(crate) fn build_handlers<C: DbCache>(
        db: Arc<DbInner<C>>,
        tracker_tx: SafeSender<TrackerMessage>,
    ) -> Vec<Box<dyn MessageHandler<UploadJob>>> {
        let parallelism = db.settings.l0_flush_parallelism;
        let upload_slots = Arc::new(Semaphore::new(parallelism));
        // A failed upload retries after `manifest_poll_interval`, capped so a
        // long poll interval does not stretch upload retries with it.
        let retry_backoff = db.settings.manifest_poll_interval.min(MAX_RETRY_DELAY);
        (0..parallelism)
            .map(|_| {
                Box::new(UploadHandler::new(
                    Arc::clone(&db),
                    tracker_tx.clone(),
                    retry_backoff,
                    Arc::clone(&upload_slots),
                )) as Box<dyn MessageHandler<UploadJob>>
            })
            .collect()
    }

    /// Submits a new upload job.
    pub(crate) fn submit(&self, job: UploadJob) -> Result<(), SlateDBError> {
        self.jobs_tx.send(job)
    }

    pub(crate) async fn shutdown(executor: &MessageHandlerExecutor) {
        if let Err(e) = executor.shutdown_task(UPLOADER_TASK_NAME).await {
            warn!("failed to shutdown l0 sst uploader [error={:?}]", e);
        }
    }
}

/// Streams each job's SSTs under the shared upload limit.
pub(crate) struct UploadHandler<C> {
    db: Arc<DbInner<C>>,
    tracker_tx: SafeSender<TrackerMessage>,
    retry_backoff: Duration,
    upload_slots: Arc<Semaphore>,
}

impl<C: DbCache> UploadHandler<C> {
    pub(crate) fn new(
        db: Arc<DbInner<C>>,
        tracker_tx: SafeSender<TrackerMessage>,
        retry_backoff: Duration,
        upload_slots: Arc<Semaphore>,
    ) -> Self {
        Self {
            db,
            tracker_tx,
            retry_backoff,
            upload_slots,
        }
    }

    async fn upload_with_retry(&self, job: &UploadJob) -> Result<UploadedMemtable, SlateDBError> {
        let first_seq = job
            .imm_memtable
            .table()
            .first_seq()
            .expect("flush of l0 with no entries");
        let last_seq = job
            .imm_memtable
            .table()
            .last_seq()
            .expect("flush of l0 with no entries");
        // Read the retention boundary once, before the first attempt
        // below. Every retry reuses this same value, so every attempt
        // keeps the same entries.
        let min_retention_seq = self.db.compute_flush_retention_seq(last_seq);

        let segments = loop {
            match self
                .db
                .stream_imm_ssts(
                    job.imm_memtable.table(),
                    min_retention_seq,
                    &job.segment_sst_ids,
                    &self.upload_slots,
                )
                .await
            {
                Ok(segments) => break segments,
                Err(e) if should_retry_upload_error(&e) => {
                    // When the WAL is enabled and the database is shutting
                    // down, give up immediately. The data is already durable
                    // in the WAL and will be recovered on the next startup.
                    if self.db.wal_enabled && self.db.check_closed().is_err() {
                        info!("skipping l0 flush retry during shutdown [error={:?}]", e);
                        return Err(e);
                    }
                    self.db.system_clock.sleep(self.retry_backoff).await;
                }
                Err(e) => return Err(e),
            }
        };

        let written_bytes: u64 = segments.iter().map(|s| s.encoded_bytes).sum();
        self.db.db_stats.l0_flush_bytes.increment(written_bytes);

        Ok(UploadedMemtable {
            imm_memtable: Arc::clone(&job.imm_memtable),
            segments,
            first_seq,
            last_seq,
        })
    }
}

#[async_trait]
impl<C: DbCache> MessageHandler<UploadJob> for UploadHandler<C> {
    async fn handle(&mut self, job: UploadJob) -> Result<(), SlateDBError> {
        let success = self.upload_with_retry(&job).await?;
        self.tracker_tx
            .send(TrackerMessage::UploadComplete(success))?;
        Ok(())
    }

    async fn cleanup(
        &mut self,
        mut messages: BoxStream<'async_trait, UploadJob>,
        result: Result<(), SlateDBError>,
    ) -> Result<(), SlateDBError> {
        // On clean shutdown, drain remaining jobs.
        if result.is_ok() {
            while let Some(job) = messages.next().await {
                let success = self.upload_with_retry(&job).await?;
                self.tracker_tx
                    .send(TrackerMessage::UploadComplete(success))?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{should_retry_upload_error, TrackerMessage, UploadJob, Uploader};
    use crate::block_cache_policy::BlockCachePolicy;
    use crate::config::Settings;
    use crate::db::DbInner;
    use crate::db_cache::test_utils::TestCache;
    use crate::db_cache::{CacheKind, CacheTarget, CachedKey, DbCache, DbCacheWrapper};
    use crate::db_state::{SsTableId, SsTableView};
    use crate::db_status::{ClosedResultWriter, DbStatusManager};
    use crate::error::SlateDBError;
    use crate::format::sst::SsTableFormat;
    use crate::iter::RowEntryIterator;
    use crate::manifest::ManifestCore;
    use crate::mem_table::ImmutableMemtable;
    use crate::oracle::Oracle;
    use crate::paths::PathResolver;
    use crate::retrying_object_store::MAX_RETRY_DELAY;
    use crate::sst_iter::{SstIterator, SstIteratorOptions};
    use crate::tablestore::{TableStore, TableStoreKind};
    use crate::test_utils::{FixedThreeBytePrefixExtractor, GatedObjectStore};
    use crate::types::{RowEntry, ValueDeletable};
    use crate::utils::WatchableOnceCell;

    use crate::wal::test_utils::FakeWalWriter;
    use crate::wal::WalWriter;
    use bytes::Bytes;
    use fail_parallel::FailPointRegistry;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::ObjectStore;
    use slatedb_common::clock::{DefaultSystemClock, SystemClock};
    use slatedb_common::metrics::MetricsRecorderHelper;
    use slatedb_common::DbRand;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::runtime::Handle;
    use tokio::sync::Semaphore;
    use tokio::time::timeout;
    use ulid::Ulid;

    fn not_supported_error() -> object_store::Error {
        object_store::Error::NotSupported {
            source: Box::new(std::io::Error::other("not supported")),
        }
    }

    #[test]
    fn should_not_retry_not_supported_upload_error() {
        let direct = SlateDBError::from(not_supported_error());
        assert!(!should_retry_upload_error(&direct));

        let wrapped = SlateDBError::from(std::io::Error::from(not_supported_error()));
        assert!(!should_retry_upload_error(&wrapped));
    }

    #[test]
    fn should_retry_io_error_without_object_store_source() {
        let error = SlateDBError::from(std::io::Error::other("temporary failure"));
        assert!(should_retry_upload_error(&error));
    }

    /// Build a pre-allocated id map for a test job, mirroring dispatch-time
    /// allocation: one id per segment prefix, falling back to the empty prefix
    /// when no extractor recorded segments. The tracker owns the real
    /// allocation path; tests only need a valid map covering the built SSTs.
    fn preallocate_ids(imm: &ImmutableMemtable) -> BTreeMap<Bytes, Ulid> {
        let mut prefixes = imm.touched_segments();
        if prefixes.is_empty() {
            prefixes.insert(Bytes::new());
        }
        prefixes.into_iter().map(|p| (p, Ulid::new())).collect()
    }

    async fn setup_db(path: &str, fp_registry: Arc<FailPointRegistry>) -> Arc<DbInner> {
        setup_db_with_extractor(path, fp_registry, None).await
    }

    async fn setup_db_with_settings(
        path: &str,
        fp_registry: Arc<FailPointRegistry>,
        settings: Settings,
    ) -> Arc<DbInner> {
        setup_db_with_cache_policy(
            path,
            fp_registry,
            settings,
            None,
            None,
            BlockCachePolicy::default(),
        )
        .await
    }

    async fn setup_db_with_extractor(
        path: &str,
        fp_registry: Arc<FailPointRegistry>,
        segment_extractor: Option<Arc<dyn crate::prefix_extractor::PrefixExtractor>>,
    ) -> Arc<DbInner> {
        setup_db_with_cache_policy(
            path,
            fp_registry,
            Settings::default(),
            segment_extractor,
            None,
            BlockCachePolicy::default(),
        )
        .await
    }

    async fn setup_db_with_cache_policy<C: DbCache>(
        path: &str,
        fp_registry: Arc<FailPointRegistry>,
        settings: Settings,
        segment_extractor: Option<Arc<dyn crate::prefix_extractor::PrefixExtractor>>,
        cache: Option<Arc<C>>,
        block_cache_policy: BlockCachePolicy,
    ) -> Arc<DbInner<C>> {
        setup_db_with_object_store(
            path,
            fp_registry,
            settings,
            segment_extractor,
            cache,
            block_cache_policy,
            Arc::new(InMemory::new()),
        )
        .await
    }

    async fn setup_db_with_object_store<C: DbCache>(
        path: &str,
        fp_registry: Arc<FailPointRegistry>,
        settings: Settings,
        segment_extractor: Option<Arc<dyn crate::prefix_extractor::PrefixExtractor>>,
        cache: Option<Arc<C>>,
        block_cache_policy: BlockCachePolicy,
        object_store: Arc<dyn ObjectStore>,
    ) -> Arc<DbInner<C>> {
        let system_clock: Arc<dyn SystemClock> = Arc::new(DefaultSystemClock::new());
        let rand = Arc::new(DbRand::new(42));
        let db_metrics = MetricsRecorderHelper::noop();
        let manifest_store = Arc::new(crate::manifest::store::ManifestStore::new(
            &Path::from(path),
            Arc::clone(&object_store),
        ));
        let stored_manifest = crate::manifest::store::StoredManifest::create_new_db(
            manifest_store,
            ManifestCore::new_with_wal_object_store(None),
            Arc::clone(&system_clock),
        )
        .await
        .unwrap();
        let table_store = Arc::new(TableStore::new_with_cache_and_fp_registry(
            Arc::clone(&object_store),
            SsTableFormat::default(),
            PathResolver::from_root(Path::from(path)),
            fp_registry.clone(),
            cache.map(DbCacheWrapper::unscoped),
            TableStoreKind::Main,
            block_cache_policy,
        ));
        let status_manager = DbStatusManager::new(0);
        let (write_tx, _) =
            crate::utils::SafeSender::unbounded_channel(status_manager.result_reader());
        let wal_writer = Box::new(FakeWalWriter::new(0));
        Arc::new(
            DbInner::new(
                settings,
                Arc::clone(&system_clock),
                Arc::clone(&rand),
                Arc::clone(&table_store),
                stored_manifest.prepare_dirty().unwrap(),
                Arc::new(crate::memtable_flusher::MemtableFlusher::new(
                    &status_manager,
                )),
                write_tx,
                wal_writer.observer(),
                db_metrics,
                fp_registry,
                None,
                Arc::new(status_manager),
                segment_extractor,
            )
            .await
            .unwrap(),
        )
    }

    fn freeze_imm<C: DbCache>(
        db: &DbInner<C>,
        key: &[u8],
        value: &[u8],
        seq: u64,
    ) -> Arc<ImmutableMemtable> {
        let mut guard = db.state.write();
        guard.memtable().put(RowEntry::new_value(key, value, seq));
        guard.freeze_memtable(0);
        guard.state().imm_memtable.front().cloned().unwrap()
    }

    fn next_upload_job<C: DbCache>(
        db: &DbInner<C>,
        key: &[u8],
        value: &[u8],
        seq: u64,
    ) -> UploadJob {
        let imm_memtable = freeze_imm(db, key, value, seq);
        let segment_sst_ids = preallocate_ids(&imm_memtable);
        UploadJob::new(imm_memtable, segment_sst_ids)
    }

    fn segmented_job<C: DbCache>(
        db: &DbInner<C>,
        first_seq: u64,
        segment_count: usize,
    ) -> UploadJob {
        let mut guard = db.state.write();
        let prefixes = (0..segment_count)
            .map(|i| {
                let prefix = format!("{i:03}");
                let key = format!("{prefix}-key");
                guard.memtable().put(RowEntry::new_value(
                    key.as_bytes(),
                    b"value",
                    first_seq + i as u64,
                ));
                Bytes::from(prefix)
            })
            .collect();
        guard.memtable().table().record_touched_segments(prefixes);
        guard.freeze_memtable(0);
        let imm = guard.state().imm_memtable.front().cloned().unwrap();
        UploadJob::new(Arc::clone(&imm), preallocate_ids(&imm))
    }

    async fn setup_gated_db(parallelism: usize) -> (Arc<DbInner>, Arc<GatedObjectStore>) {
        setup_gated_db_with_extractor(parallelism, true).await
    }

    async fn setup_gated_db_with_extractor(
        parallelism: usize,
        segmented: bool,
    ) -> (Arc<DbInner>, Arc<GatedObjectStore>) {
        let store = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        let db = setup_db_with_object_store(
            "/tmp/test_shared_l0_upload_slots",
            Arc::new(FailPointRegistry::new()),
            Settings {
                l0_flush_parallelism: parallelism,
                ..Settings::default()
            },
            segmented.then(|| {
                Arc::new(FixedThreeBytePrefixExtractor)
                    as Arc<dyn crate::prefix_extractor::PrefixExtractor>
            }),
            None,
            BlockCachePolicy::default(),
            store.clone(),
        )
        .await;
        store.put_opts_gate.close();
        (db, store)
    }

    #[rstest::rstest]
    #[case(1, 1, true)]
    #[case(3, 1, true)]
    #[case(3, 3, true)]
    #[case(3, 6, false)]
    #[tokio::test]
    async fn should_share_upload_limit_across_segments_and_memtables(
        #[case] parallelism: usize,
        #[case] memtables: usize,
        #[case] segmented: bool,
    ) {
        let (db, store) = setup_gated_db_with_extractor(parallelism, segmented).await;
        let segment_count = if segmented { 4 } else { 1 };
        let baseline = store.put_opts_gate.arrivals();
        let test = start_test_uploader(&db);
        let mut expected_ids = BTreeMap::new();
        for i in 0..memtables {
            let first_seq = (i * segment_count + 1) as u64;
            let job = if segmented {
                segmented_job(&db, first_seq, segment_count)
            } else {
                next_upload_job(&db, b"000-key", b"value", first_seq)
            };
            expected_ids.insert(
                job.imm_memtable.table().first_seq().unwrap(),
                job.segment_sst_ids.clone(),
            );
            test.submit(job).unwrap();
        }
        timeout(
            Duration::from_secs(5),
            store
                .put_opts_gate
                .wait_for_arrivals(baseline + parallelism),
        )
        .await
        .unwrap();
        assert!(test.tracker_rx.is_empty());
        assert!(
            timeout(
                Duration::from_millis(50),
                store
                    .put_opts_gate
                    .wait_for_arrivals(baseline + parallelism + 1)
            )
            .await
            .is_err(),
            "uploads exceeded the shared limit"
        );

        store.put_opts_gate.admit(1);
        timeout(
            Duration::from_secs(5),
            store
                .put_opts_gate
                .wait_for_arrivals(baseline + parallelism + 1),
        )
        .await
        .unwrap();
        assert!(
            timeout(
                Duration::from_millis(50),
                store
                    .put_opts_gate
                    .wait_for_arrivals(baseline + parallelism + 2)
            )
            .await
            .is_err(),
            "one free slot admitted more than one upload"
        );
        store.put_opts_gate.release();

        for _ in 0..memtables {
            let TrackerMessage::UploadComplete(uploaded) =
                timeout(Duration::from_secs(5), test.tracker_rx.recv())
                    .await
                    .unwrap()
                    .unwrap()
            else {
                panic!("expected upload completion");
            };
            assert_eq!(uploaded.segments.len(), segment_count);
            let ids = expected_ids.remove(&uploaded.first_seq).unwrap();
            for (i, segment) in uploaded.segments.iter().enumerate() {
                let prefix = if segmented {
                    Bytes::from(format!("{i:03}"))
                } else {
                    Bytes::new()
                };
                assert_eq!(segment.prefix, prefix);
                assert_eq!(segment.sst_handle.id, SsTableId::from(ids[&segment.prefix]));
                let view = SsTableView::identity(segment.sst_handle.clone());
                let mut iter = SstIterator::new_owned_initialized(
                    ..,
                    view,
                    Arc::clone(&db.table_store),
                    SstIteratorOptions::default(),
                )
                .await
                .unwrap()
                .unwrap();
                let entry = iter.next().await.unwrap().unwrap();
                assert_eq!(entry.key, Bytes::from(format!("{i:03}-key")));
                assert_eq!(entry.seq, uploaded.first_seq + i as u64);
                assert_eq!(
                    entry.value,
                    ValueDeletable::Value(Bytes::from_static(b"value"))
                );
                assert!(iter.next().await.unwrap().is_none());
            }
        }
        assert!(expected_ids.is_empty());
        test.shutdown().await;
    }

    #[tokio::test]
    async fn should_cancel_uploads_after_a_build_error() {
        let (db, store) = setup_gated_db(2).await;
        let mut job = segmented_job(&db, 1, 3);
        job.segment_sst_ids.remove(&Bytes::from_static(b"001"));
        let slots = Arc::new(Semaphore::new(2));
        let result = timeout(
            Duration::from_secs(1),
            db.stream_imm_ssts(job.imm_memtable.table(), None, &job.segment_sst_ids, &slots),
        )
        .await
        .expect("a build error must cancel pending uploads");
        assert!(matches!(result, Err(SlateDBError::InvalidDBState)));
        assert_eq!(slots.available_permits(), 2);
        store.put_opts_gate.release();
    }

    #[tokio::test]
    async fn should_abort_large_sibling_when_another_segment_fails_fatally() {
        let (db, store) = setup_gated_db(2).await;
        store.multipart_complete_gate.close();
        let baseline = store.put_opts_gate.arrivals();
        let job = {
            let mut guard = db.state.write();
            guard.memtable().put(RowEntry::new_value(
                b"000-key",
                &vec![7; 11 * 1024 * 1024],
                1,
            ));
            guard
                .memtable()
                .put(RowEntry::new_value(b"001-key", b"value", 2));
            guard.memtable().table().record_touched_segments(
                [Bytes::from_static(b"000"), Bytes::from_static(b"001")].into(),
            );
            guard.freeze_memtable(0);
            let imm = guard.state().imm_memtable.front().cloned().unwrap();
            UploadJob::new(Arc::clone(&imm), preallocate_ids(&imm))
        };
        let slots = Arc::new(Semaphore::new(2));
        let task = tokio::spawn({
            let db = Arc::clone(&db);
            let slots = Arc::clone(&slots);
            async move {
                db.stream_imm_ssts(job.imm_memtable.table(), None, &job.segment_sst_ids, &slots)
                    .await
            }
        });
        timeout(Duration::from_secs(5), async {
            store.multipart_complete_gate.wait_for_arrivals(1).await;
            store.put_opts_gate.wait_for_arrivals(baseline + 1).await;
        })
        .await
        .unwrap();

        store.put_opts_gate.set_error(not_supported_error);
        store.put_opts_gate.admit(1);
        let result = timeout(Duration::from_secs(1), task)
            .await
            .expect("a fatal error must stop the large sibling upload")
            .unwrap();

        assert!(matches!(result, Err(SlateDBError::IoError(ref error))
            if error.to_string().contains("not supported")));
        assert_eq!(slots.available_permits(), 2);
        assert_eq!(
            store
                .multipart_aborts
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        store.multipart_complete_gate.release();
        store.put_opts_gate.clear_error();
        store.put_opts_gate.release();
    }

    #[rstest::rstest]
    #[case(2)]
    #[case(4)]
    #[tokio::test]
    async fn should_cancel_sibling_uploads_after_a_fatal_close_error(#[case] segments: usize) {
        let (db, store) = setup_gated_db(2).await;
        let baseline = store.put_opts_gate.arrivals();
        let job = segmented_job(&db, 1, segments);
        let slots = Arc::new(Semaphore::new(2));
        let task = tokio::spawn({
            let db = Arc::clone(&db);
            let slots = Arc::clone(&slots);
            async move {
                db.stream_imm_ssts(job.imm_memtable.table(), None, &job.segment_sst_ids, &slots)
                    .await
            }
        });
        timeout(
            Duration::from_secs(5),
            store.put_opts_gate.wait_for_arrivals(baseline + 2),
        )
        .await
        .unwrap();
        store.put_opts_gate.set_error(not_supported_error);
        store.put_opts_gate.admit(1);
        // Keep the sibling blocked until the flush reports the permanent error.
        let result = timeout(Duration::from_secs(1), task)
            .await
            .expect("a fatal close error must cancel sibling uploads")
            .unwrap();
        assert!(matches!(result, Err(SlateDBError::IoError(ref error))
            if error.to_string().contains("not supported")));
        assert_eq!(slots.available_permits(), 2);
        assert_eq!(store.put_opts_gate.arrivals(), baseline + 2);
        store.put_opts_gate.clear_error();
        store.put_opts_gate.release();

        let job = segmented_job(&db, 5, 3);
        let uploaded = db
            .stream_imm_ssts(job.imm_memtable.table(), None, &job.segment_sst_ids, &slots)
            .await
            .unwrap();
        assert_eq!(uploaded.len(), 3);
    }

    #[tokio::test]
    async fn should_settle_sibling_uploads_after_a_retryable_close_error() {
        let (db, store) = setup_gated_db(2).await;
        let baseline = store.put_opts_gate.arrivals();
        let job = segmented_job(&db, 1, 4);
        let slots = Arc::new(Semaphore::new(2));
        let task = tokio::spawn({
            let db = Arc::clone(&db);
            let slots = Arc::clone(&slots);
            async move {
                db.stream_imm_ssts(job.imm_memtable.table(), None, &job.segment_sst_ids, &slots)
                    .await
            }
        });
        timeout(
            Duration::from_secs(5),
            store.put_opts_gate.wait_for_arrivals(baseline + 2),
        )
        .await
        .unwrap();
        store
            .put_opts_gate
            .set_error(|| object_store::Error::Generic {
                store: "test",
                source: Box::new(std::io::Error::other("temporary failure")),
            });
        store.put_opts_gate.admit(1);
        timeout(Duration::from_secs(5), async {
            while slots.available_permits() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            timeout(
                Duration::from_millis(50),
                store.put_opts_gate.wait_for_arrivals(baseline + 3)
            )
            .await
            .is_err(),
            "a failed flush started another upload"
        );
        assert!(!task.is_finished(), "a sibling upload is still running");
        store.put_opts_gate.clear_error();
        store.put_opts_gate.release();
        let result = timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(result, Err(error) if should_retry_upload_error(&error)));
        assert_eq!(slots.available_permits(), 2);

        let job = segmented_job(&db, 5, 3);
        let uploaded = db
            .stream_imm_ssts(job.imm_memtable.table(), None, &job.segment_sst_ids, &slots)
            .await
            .unwrap();
        assert_eq!(uploaded.len(), 3);
    }

    #[tokio::test]
    async fn should_release_upload_slots_when_flush_is_cancelled() {
        let (db, store) = setup_gated_db(2).await;
        let baseline = store.put_opts_gate.arrivals();
        let job = segmented_job(&db, 1, 4);
        let slots = Arc::new(Semaphore::new(2));
        let task = tokio::spawn({
            let db = Arc::clone(&db);
            let slots = Arc::clone(&slots);
            async move {
                db.stream_imm_ssts(job.imm_memtable.table(), None, &job.segment_sst_ids, &slots)
                    .await
            }
        });
        timeout(
            Duration::from_secs(5),
            store.put_opts_gate.wait_for_arrivals(baseline + 2),
        )
        .await
        .unwrap();
        task.abort();
        assert!(matches!(task.await, Err(error) if error.is_cancelled()));
        let permits = timeout(Duration::from_secs(5), slots.acquire_many(2))
            .await
            .unwrap()
            .unwrap();
        drop(permits);
        store.put_opts_gate.release();
        let job = segmented_job(&db, 5, 3);
        let uploaded = db
            .stream_imm_ssts(job.imm_memtable.table(), None, &job.segment_sst_ids, &slots)
            .await
            .unwrap();
        assert_eq!(uploaded.len(), 3);
        assert_eq!(slots.available_permits(), 2);
    }

    struct TestUploader {
        uploader: Uploader,
        tracker_rx: async_channel::Receiver<TrackerMessage>,
        executor: Arc<crate::dispatcher::MessageHandlerExecutor>,
        closed_result: WatchableOnceCell<Result<(), SlateDBError>>,
    }

    impl TestUploader {
        /// Wait for the executor to report a closed result (error or clean shutdown).
        async fn await_closed(&self) -> Result<(), SlateDBError> {
            self.closed_result.reader().await_value().await
        }

        async fn shutdown(&self) {
            Uploader::shutdown(&self.executor).await;
        }
    }

    impl std::ops::Deref for TestUploader {
        type Target = Uploader;
        fn deref(&self) -> &Self::Target {
            &self.uploader
        }
    }

    fn start_test_uploader<C: DbCache>(db: &Arc<DbInner<C>>) -> TestUploader {
        let closed_result: WatchableOnceCell<Result<(), SlateDBError>> = WatchableOnceCell::new();
        let system_clock: Arc<dyn SystemClock> = Arc::new(DefaultSystemClock::new());
        let (tracker_tx, tracker_rx) =
            crate::utils::SafeSender::unbounded_channel(closed_result.result_reader());
        let executor = Arc::new(crate::dispatcher::MessageHandlerExecutor::new(
            Arc::new(closed_result.clone()),
            system_clock,
        ));
        let uploader = Uploader::start(
            Arc::clone(db),
            &closed_result,
            tracker_tx,
            &executor,
            &Handle::current(),
        )
        .unwrap();
        executor.monitor_on(&Handle::current()).unwrap();
        TestUploader {
            uploader,
            tracker_rx,
            executor,
            closed_result,
        }
    }

    #[tokio::test]
    async fn should_emit_uploaded_event_for_successful_job() {
        let db = setup_db(
            "/tmp/test_parallel_l0_flush_uploader_success",
            Arc::new(FailPointRegistry::new()),
        )
        .await;
        let job = next_upload_job(&db, b"key", b"value", 1);

        let test = start_test_uploader(&db);
        test.submit(job).unwrap();

        let msg = timeout(Duration::from_secs(5), test.tracker_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let TrackerMessage::UploadComplete(event) = msg else {
            panic!("expected UploadComplete");
        };
        assert_eq!(event.first_seq, 1);
        assert_eq!(event.last_seq, 1);

        // Verify the uploaded SST contains the expected key-value entry.
        assert_eq!(event.segments.len(), 1);
        let segment = &event.segments[0];
        assert!(segment.prefix.is_empty());
        let sst_view = SsTableView::identity(
            db.table_store
                .open_sst(&segment.sst_handle.id, Some(segment.prefix.clone()))
                .await
                .unwrap(),
        );
        let mut iter = SstIterator::new_owned_initialized(
            ..,
            sst_view,
            Arc::clone(&db.table_store),
            SstIteratorOptions::default(),
        )
        .await
        .unwrap()
        .expect("expected non-empty SST");
        let entry = iter
            .next()
            .await
            .unwrap()
            .expect("expected at least one entry");
        assert_eq!(entry.key.as_ref(), b"key");
        assert_eq!(entry.value, ValueDeletable::Value(Bytes::from("value")));
        assert_eq!(entry.seq, 1);
        assert!(
            iter.next().await.unwrap().is_none(),
            "expected exactly one entry"
        );

        test.shutdown().await;
    }

    /// Freezes one memtable holding `entries`, in order, as an upload job.
    fn upload_job_of<C: DbCache>(db: &DbInner<C>, entries: &[(&[u8], &[u8], u64)]) -> UploadJob {
        let imm_memtable = {
            let mut guard = db.state.write();
            for (key, value, seq) in entries {
                guard.memtable().put(RowEntry::new_value(key, value, *seq));
            }
            guard.freeze_memtable(0);
            guard.state().imm_memtable.front().cloned().unwrap()
        };
        let segment_sst_ids = preallocate_ids(&imm_memtable);
        UploadJob::new(imm_memtable, segment_sst_ids)
    }

    /// Uploads `job` and returns the (key, seq, value) entries of its SST.
    async fn uploaded_entries<C: DbCache>(
        db: &Arc<DbInner<C>>,
        job: UploadJob,
    ) -> Vec<(Bytes, u64, ValueDeletable)> {
        let test = start_test_uploader(db);
        test.submit(job).unwrap();
        let msg = timeout(Duration::from_secs(5), test.tracker_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let TrackerMessage::UploadComplete(event) = msg else {
            panic!("expected UploadComplete");
        };
        assert_eq!(event.segments.len(), 1);
        let segment = &event.segments[0];
        let sst_view = SsTableView::identity(
            db.table_store
                .open_sst(&segment.sst_handle.id, Some(segment.prefix.clone()))
                .await
                .unwrap(),
        );
        let mut iter = SstIterator::new_owned_initialized(
            ..,
            sst_view,
            Arc::clone(&db.table_store),
            SstIteratorOptions::default(),
        )
        .await
        .unwrap()
        .expect("expected non-empty SST");
        let mut entries = Vec::new();
        while let Some(entry) = iter.next().await.unwrap() {
            entries.push((entry.key, entry.seq, entry.value));
        }
        test.shutdown().await;
        entries
    }

    #[tokio::test]
    async fn should_drop_versions_shadowed_in_the_memtable_before_its_wal_is_durable() {
        // The WAL has made nothing durable yet (the durable watermark is 0)
        // when the memtable is frozen and uploaded. The manifest writer
        // publishes the L0 only once the WAL is durable through seq 2, so
        // the shadowed version at seq 1 is never readable from it.
        let db = setup_db(
            "/tmp/test_l0_flush_uploader_shadowed_before_wal_durable",
            Arc::new(FailPointRegistry::new()),
        )
        .await;
        assert!(db.wal_enabled);
        assert_eq!(db.oracle.last_remote_persisted_seq(), 0);
        let job = upload_job_of(&db, &[(b"key", b"value1", 1), (b"key", b"value2", 2)]);

        let entries = uploaded_entries(&db, job).await;

        assert_eq!(
            entries,
            vec![(
                Bytes::from("key"),
                2,
                ValueDeletable::Value(Bytes::from("value2"))
            )]
        );
    }

    #[tokio::test]
    async fn should_keep_a_shadowed_version_an_open_snapshot_reads() {
        let db = setup_db(
            "/tmp/test_l0_flush_uploader_shadowed_snapshot",
            Arc::new(FailPointRegistry::new()),
        )
        .await;
        let (_, snapshot_seq) = db.snapshot_manager.new_snapshot(Some(1));
        assert_eq!(snapshot_seq, 1);
        let job = upload_job_of(&db, &[(b"key", b"value1", 1), (b"key", b"value2", 2)]);

        let entries = uploaded_entries(&db, job).await;

        assert_eq!(
            entries,
            vec![
                (
                    Bytes::from("key"),
                    2,
                    ValueDeletable::Value(Bytes::from("value2"))
                ),
                (
                    Bytes::from("key"),
                    1,
                    ValueDeletable::Value(Bytes::from("value1"))
                ),
            ]
        );
    }

    #[cfg(feature = "wal_disable")]
    #[tokio::test]
    async fn should_keep_versions_above_the_durable_watermark_without_a_wal() {
        let db = setup_db_with_settings(
            "/tmp/test_l0_flush_uploader_shadowed_no_wal",
            Arc::new(FailPointRegistry::new()),
            Settings {
                wal_enabled: false,
                ..Settings::default()
            },
        )
        .await;
        assert!(!db.wal_enabled);
        let job = upload_job_of(&db, &[(b"key", b"value1", 1), (b"key", b"value2", 2)]);

        let entries = uploaded_entries(&db, job).await;

        assert_eq!(entries.len(), 2);
    }

    #[tokio::test]
    async fn should_write_sst_to_preallocated_id() {
        // The worker must write each segment SST to the id allocated at
        // dispatch (carried in the job), not mint a fresh one (RFC-0029).
        let db = setup_db(
            "/tmp/test_parallel_l0_flush_uploader_preallocated_id",
            Arc::new(FailPointRegistry::new()),
        )
        .await;
        let job = next_upload_job(&db, b"key", b"value", 1);
        let expected_id = *job
            .segment_sst_ids
            .get(&Bytes::new())
            .expect("empty-prefix id should be pre-allocated");

        let test = start_test_uploader(&db);
        test.submit(job).unwrap();

        let msg = timeout(Duration::from_secs(5), test.tracker_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let TrackerMessage::UploadComplete(event) = msg else {
            panic!("expected UploadComplete");
        };
        assert_eq!(event.segments.len(), 1);
        assert_eq!(
            event.segments[0].sst_handle.id,
            SsTableId::from(expected_id)
        );

        test.shutdown().await;
    }

    #[tokio::test]
    async fn should_apply_flush_cache_policy() {
        let cache = Arc::new(TestCache::new());
        let db = setup_db_with_cache_policy(
            "/tmp/test_parallel_l0_flush_cache_policy",
            Arc::new(FailPointRegistry::new()),
            Settings::default(),
            None,
            Some(cache.clone()),
            BlockCachePolicy::default().with_flush_targets(&[CacheTarget::Filters]),
        )
        .await;
        let job = next_upload_job(&db, b"key", b"value", 1);
        let test = start_test_uploader(&db);

        test.submit(job).unwrap();
        let msg = timeout(Duration::from_secs(5), test.tracker_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let TrackerMessage::UploadComplete(event) = msg else {
            panic!("expected UploadComplete");
        };
        let handle = &event.segments[0].sst_handle;
        let filter_key: CachedKey = (handle.id, handle.info.filter_offset).into();

        assert!(cache
            .get(CacheKind::Filter, &filter_key)
            .await
            .unwrap()
            .is_some());
        assert_eq!(cache.entry_count(), 1);
        test.shutdown().await;
    }

    #[tokio::test]
    async fn should_retry_upload_failures_until_success() {
        let fp_registry = Arc::new(FailPointRegistry::new());
        fail_parallel::cfg(
            Arc::clone(&fp_registry),
            "write-compacted-sst-io-error",
            "1*return->off",
        )
        .unwrap();
        let db = setup_db("/tmp/test_parallel_l0_flush_uploader_retry", fp_registry).await;
        let job = next_upload_job(&db, b"key", b"value", 1);

        let test = start_test_uploader(&db);
        let started = std::time::Instant::now();
        test.submit(job).unwrap();

        let msg = timeout(Duration::from_secs(5), test.tracker_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            started.elapsed() >= db.settings.manifest_poll_interval,
            "expected the job to wait out at least one retry backoff before succeeding"
        );
        let TrackerMessage::UploadComplete(event) = msg else {
            panic!("expected UploadComplete");
        };
        assert_eq!(event.first_seq, 1);
        assert_eq!(event.last_seq, 1);

        test.shutdown().await;
    }

    #[tokio::test]
    async fn should_cap_retry_backoff_below_a_long_manifest_poll_interval() {
        let fp_registry = Arc::new(FailPointRegistry::new());
        fail_parallel::cfg(
            Arc::clone(&fp_registry),
            "write-compacted-sst-io-error",
            "1*return->off",
        )
        .unwrap();
        let settings = Settings {
            manifest_poll_interval: Duration::from_secs(60),
            ..Settings::default()
        };
        let db = setup_db_with_settings(
            "/tmp/test_parallel_l0_flush_uploader_retry_backoff_cap",
            fp_registry,
            settings,
        )
        .await;
        let job = next_upload_job(&db, b"key", b"value", 1);

        let test = start_test_uploader(&db);
        let started = std::time::Instant::now();
        test.submit(job).unwrap();

        let msg = timeout(Duration::from_secs(5), test.tracker_rx.recv())
            .await
            .expect("a failed upload must retry within the backoff cap, not the poll interval")
            .unwrap();
        assert!(
            started.elapsed() >= MAX_RETRY_DELAY,
            "expected the job to wait out one capped retry backoff before succeeding"
        );
        let TrackerMessage::UploadComplete(event) = msg else {
            panic!("expected UploadComplete");
        };
        assert_eq!(event.first_seq, 1);
        assert_eq!(event.last_seq, 1);

        test.shutdown().await;
    }

    #[rstest::rstest]
    #[case(2)]
    #[case(6)]
    #[tokio::test]
    async fn should_not_retry_a_panic_after_an_upload_error(#[case] segments: usize) {
        let fp_registry = Arc::new(FailPointRegistry::new());
        fail_parallel::cfg(
            Arc::clone(&fp_registry),
            "write-compacted-sst-io-error",
            "1*return->1*panic->off",
        )
        .unwrap();
        let db = setup_db_with_extractor(
            "/tmp/test_l0_upload_error_then_panic",
            fp_registry,
            Some(Arc::new(FixedThreeBytePrefixExtractor)),
        )
        .await;
        let test = start_test_uploader(&db);
        test.submit(segmented_job(&db, 1, segments)).unwrap();
        let result = timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = test.await_closed() => result,
                Ok(_) = test.tracker_rx.recv() => panic!("a fatal flush reported upload completion"),
            }
        })
        .await
        .expect("the panic must stop the uploader");
        assert!(matches!(result, Err(SlateDBError::BackgroundTaskPanic(_))));
        assert!(test.tracker_rx.is_empty());
        test.shutdown().await;
    }

    #[tokio::test]
    async fn should_retry_the_whole_job_when_a_segment_fails() {
        let fp_registry = Arc::new(FailPointRegistry::new());
        // One segment succeeds before another fails. The retry uses the same
        // ids for every segment.
        fail_parallel::cfg(
            Arc::clone(&fp_registry),
            "write-compacted-sst-io-error",
            "1*off->1*return->off",
        )
        .unwrap();
        let db = setup_db_with_extractor(
            "/tmp/test_parallel_l0_flush_uploader_multi_segment_retry",
            fp_registry,
            Some(Arc::new(FixedThreeBytePrefixExtractor)),
        )
        .await;
        {
            let mut guard = db.state.write();
            for (key, value, seq) in [(&b"aaa-1"[..], b"v1", 1), (&b"bbb-1"[..], b"v2", 2)] {
                guard.memtable().put(RowEntry::new_value(key, value, seq));
            }
            guard
                .memtable()
                .table()
                .record_touched_segments(std::collections::BTreeSet::from([
                    Bytes::from_static(b"aaa"),
                    Bytes::from_static(b"bbb"),
                ]));
            guard.freeze_memtable(0);
        }
        let imm_memtable = db
            .state
            .read()
            .state()
            .imm_memtable
            .front()
            .cloned()
            .unwrap();
        let segment_sst_ids = preallocate_ids(&imm_memtable);
        let job = UploadJob::new(imm_memtable, segment_sst_ids);

        let test = start_test_uploader(&db);
        test.submit(job).unwrap();

        let msg = timeout(Duration::from_secs(5), test.tracker_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let TrackerMessage::UploadComplete(event) = msg else {
            panic!("expected UploadComplete");
        };
        let prefixes: Vec<&[u8]> = event.segments.iter().map(|s| s.prefix.as_ref()).collect();
        assert_eq!(prefixes, vec![&b"aaa"[..], &b"bbb"[..]]);
        for segment in &event.segments {
            db.table_store
                .open_sst(&segment.sst_handle.id, Some(segment.prefix.clone()))
                .await
                .expect("uploaded SST should be readable");
        }

        test.shutdown().await;
    }

    #[tokio::test]
    async fn should_rebuild_from_memtable_when_a_mid_sst_block_write_fails() {
        let fp_registry = Arc::new(FailPointRegistry::new());
        fail_parallel::cfg(
            Arc::clone(&fp_registry),
            "write-compacted-sst-io-error",
            "1*off->1*return->off",
        )
        .unwrap();
        let db = setup_db(
            "/tmp/test_parallel_l0_flush_uploader_mid_block_retry",
            fp_registry,
        )
        .await;

        let value = vec![b'x'; 1024];
        let entry_count = 32u64;
        {
            let mut guard = db.state.write();
            for seq in 1..=entry_count {
                let key = format!("key-{seq:04}");
                guard
                    .memtable()
                    .put(RowEntry::new_value(key.as_bytes(), &value, seq));
            }
            guard.freeze_memtable(0);
        }
        let imm_memtable = db
            .state
            .read()
            .state()
            .imm_memtable
            .front()
            .cloned()
            .unwrap();
        let segment_sst_ids = preallocate_ids(&imm_memtable);
        let job = UploadJob::new(imm_memtable, segment_sst_ids);

        let test = start_test_uploader(&db);
        let started = std::time::Instant::now();
        test.submit(job).unwrap();

        let msg = timeout(Duration::from_secs(5), test.tracker_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            started.elapsed() >= db.settings.manifest_poll_interval,
            "expected a mid-SST block write to fail and force one retry backoff"
        );
        let TrackerMessage::UploadComplete(event) = msg else {
            panic!("expected UploadComplete");
        };
        assert_eq!(event.first_seq, 1);
        assert_eq!(event.last_seq, entry_count);
        assert_eq!(event.segments.len(), 1);

        let sst_view = SsTableView::identity(
            db.table_store
                .open_sst(&event.segments[0].sst_handle.id, Some(Bytes::new()))
                .await
                .expect("rebuilt SST should be readable"),
        );
        let mut iter = SstIterator::new_owned_initialized(
            ..,
            sst_view,
            Arc::clone(&db.table_store),
            SstIteratorOptions::default(),
        )
        .await
        .unwrap()
        .expect("expected non-empty SST");
        let mut seen = 0u64;
        while let Some(entry) = iter.next().await.unwrap() {
            seen += 1;
            assert_eq!(entry.key.as_ref(), format!("key-{seen:04}").as_bytes());
            assert_eq!(entry.seq, seen);
        }
        assert_eq!(seen, entry_count);

        test.shutdown().await;
    }

    #[tokio::test]
    async fn should_emit_fatal_event_for_build_failure() {
        let db = setup_db(
            "/tmp/test_parallel_l0_flush_uploader_build_failure",
            Arc::new(FailPointRegistry::new()),
        )
        .await;
        {
            let mut guard = db.state.write();
            guard
                .memtable()
                .put(RowEntry::new_merge(b"key", b"merge_operand", 1));
            guard.freeze_memtable(0);
        }
        let imm_memtable = db
            .state
            .read()
            .state()
            .imm_memtable
            .front()
            .cloned()
            .unwrap();
        let segment_sst_ids = preallocate_ids(&imm_memtable);
        let job = UploadJob::new(imm_memtable, segment_sst_ids);

        let test = start_test_uploader(&db);
        test.submit(job).unwrap();

        // The worker returns a fatal error. Wait for the executor to
        // propagate it to closed_result.
        let result = timeout(Duration::from_secs(5), test.await_closed())
            .await
            .expect("timed out waiting for fatal error");
        assert!(result.is_err());
        assert!(
            !matches!(result, Err(SlateDBError::Closed)),
            "expected specific error, got Closed"
        );
    }

    #[tokio::test]
    async fn should_process_multiple_jobs() {
        let db = setup_db(
            "/tmp/test_parallel_l0_flush_uploader_multiple",
            Arc::new(FailPointRegistry::new()),
        )
        .await;
        let job1 = next_upload_job(&db, b"key1", b"value1", 1);
        let job2 = next_upload_job(&db, b"key2", b"value2", 2);

        let test = start_test_uploader(&db);
        test.submit(job1).unwrap();
        test.submit(job2).unwrap();

        // Collect both upload completions.
        let mut uploaded_seqs = Vec::new();
        for _ in 0..2 {
            let msg = timeout(Duration::from_secs(5), test.tracker_rx.recv())
                .await
                .unwrap()
                .unwrap();
            if let TrackerMessage::UploadComplete(uploaded) = msg {
                uploaded_seqs.push(uploaded.last_seq);
            }
        }
        uploaded_seqs.sort();
        assert_eq!(uploaded_seqs, vec![1, 2]);

        test.shutdown().await;
    }

    #[tokio::test]
    async fn submit_should_fail_after_worker_fatal_error() {
        let db = setup_db(
            "/tmp/test_parallel_l0_flush_uploader_submit_after_fatal",
            Arc::new(FailPointRegistry::new()),
        )
        .await;

        // Create a merge entry without a merge operator — this causes a
        // fatal build error in the worker.
        {
            let mut guard = db.state.write();
            guard
                .memtable()
                .put(RowEntry::new_merge(b"key", b"operand", 1));
            guard.freeze_memtable(0);
        }
        let imm_memtable = db
            .state
            .read()
            .state()
            .imm_memtable
            .front()
            .cloned()
            .unwrap();
        let segment_sst_ids = preallocate_ids(&imm_memtable);
        let bad_job = UploadJob::new(imm_memtable, segment_sst_ids);

        let test = start_test_uploader(&db);
        test.submit(bad_job).unwrap();

        // Wait for the executor to propagate the error to closed_result.
        let result = timeout(Duration::from_secs(5), test.await_closed())
            .await
            .expect("timed out waiting for fatal error");
        assert!(result.is_err());

        // Subsequent submits should fail with the specific error.
        let err = test
            .submit(next_upload_job(&db, b"key2", b"value2", 2))
            .unwrap_err();
        assert!(
            !matches!(err, SlateDBError::Closed),
            "expected specific error, got Closed"
        );
    }

    #[tokio::test]
    async fn should_stop_retrying_on_shutdown_when_wal_enabled() {
        let fp_registry = Arc::new(FailPointRegistry::new());
        fail_parallel::cfg(
            Arc::clone(&fp_registry),
            "write-compacted-sst-io-error",
            "return",
        )
        .unwrap();
        let db = setup_db(
            "/tmp/test_parallel_l0_flush_uploader_shutdown_retry",
            fp_registry,
        )
        .await;
        assert!(db.wal_enabled);
        let job = next_upload_job(&db, b"key", b"value", 1);

        let test = start_test_uploader(&db);
        test.submit(job).unwrap();

        // Mark the database as closed (simulates Db::close()).
        db.status_manager.write_result(Ok(()));

        // The uploader should give up retrying and report the error.
        let result = timeout(Duration::from_secs(5), test.await_closed())
            .await
            .expect("uploader should stop retrying on shutdown");
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn should_emit_one_segment_handle_per_prefix() {
        let fp_registry = Arc::new(FailPointRegistry::new());
        let db = setup_db_with_extractor(
            "/tmp/test_parallel_l0_flush_uploader_multi_segment",
            fp_registry,
            Some(Arc::new(FixedThreeBytePrefixExtractor)),
        )
        .await;
        // Stage three segments worth of entries in a single memtable, then
        // freeze it. The uploader should emit a single UploadComplete with
        // three SegmentedSstHandles, sorted by prefix.
        {
            let mut guard = db.state.write();
            for (key, value, seq) in [
                (&b"aaa-1"[..], b"v1", 1),
                (&b"aaa-2"[..], b"v2", 2),
                (&b"bbb-1"[..], b"v3", 3),
                (&b"ccc-1"[..], b"v4", 4),
            ] {
                guard.memtable().put(RowEntry::new_value(key, value, seq));
            }
            // The production write path stamps these inline; this
            // test bypasses that, so record explicitly.
            guard
                .memtable()
                .table()
                .record_touched_segments(std::collections::BTreeSet::from([
                    Bytes::from_static(b"aaa"),
                    Bytes::from_static(b"bbb"),
                    Bytes::from_static(b"ccc"),
                ]));
            guard.freeze_memtable(0);
        }
        let imm_memtable = db
            .state
            .read()
            .state()
            .imm_memtable
            .front()
            .cloned()
            .unwrap();
        let segment_sst_ids = preallocate_ids(&imm_memtable);
        let job = UploadJob::new(imm_memtable, segment_sst_ids);

        let test = start_test_uploader(&db);
        test.submit(job).unwrap();

        let msg = timeout(Duration::from_secs(5), test.tracker_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let TrackerMessage::UploadComplete(uploaded) = msg else {
            panic!("expected UploadComplete");
        };
        assert_eq!(uploaded.first_seq, 1);
        assert_eq!(uploaded.last_seq, 4);
        let prefixes: Vec<&[u8]> = uploaded
            .segments
            .iter()
            .map(|s| s.prefix.as_ref())
            .collect();
        assert_eq!(prefixes, vec![&b"aaa"[..], &b"bbb"[..], &b"ccc"[..]]);

        // Each SST exists in object storage with a unique id.
        let mut ids = std::collections::HashSet::new();
        for segment in &uploaded.segments {
            db.table_store
                .open_sst(&segment.sst_handle.id, Some(segment.prefix.clone()))
                .await
                .expect("uploaded SST should be readable");
            assert!(ids.insert(segment.sst_handle.id));
        }

        test.shutdown().await;
    }

    #[tokio::test]
    async fn should_stop_retrying_multi_segment_job_on_shutdown_when_wal_enabled() {
        // A multi-segment job streams and uploads all of its segments as one
        // unit, retried as a whole on failure. Configure the fail point to
        // fail every write and verify the single retry loop still observes
        // the shutdown signal and gives up, rather than retrying forever.
        let fp_registry = Arc::new(FailPointRegistry::new());
        fail_parallel::cfg(
            Arc::clone(&fp_registry),
            "write-compacted-sst-io-error",
            "return",
        )
        .unwrap();
        let db = setup_db_with_extractor(
            "/tmp/test_parallel_l0_flush_uploader_multi_segment_shutdown",
            fp_registry,
            Some(Arc::new(FixedThreeBytePrefixExtractor)),
        )
        .await;
        assert!(db.wal_enabled);
        // Stage entries that route to three distinct segments.
        {
            let mut guard = db.state.write();
            for (key, value, seq) in [
                (&b"aaa-1"[..], b"v1", 1),
                (&b"bbb-1"[..], b"v2", 2),
                (&b"ccc-1"[..], b"v3", 3),
            ] {
                guard.memtable().put(RowEntry::new_value(key, value, seq));
            }
            // The production write path stamps these inline; this test
            // bypasses that, so record explicitly.
            guard
                .memtable()
                .table()
                .record_touched_segments(std::collections::BTreeSet::from([
                    Bytes::from_static(b"aaa"),
                    Bytes::from_static(b"bbb"),
                    Bytes::from_static(b"ccc"),
                ]));
            guard.freeze_memtable(0);
        }
        let imm_memtable = db
            .state
            .read()
            .state()
            .imm_memtable
            .front()
            .cloned()
            .unwrap();
        let segment_sst_ids = preallocate_ids(&imm_memtable);
        let job = UploadJob::new(imm_memtable, segment_sst_ids);

        let test = start_test_uploader(&db);
        test.submit(job).unwrap();

        // Mark the database as closed (simulates Db::close()). Every
        // in-flight per-segment upload future should bail out.
        db.status_manager.write_result(Ok(()));

        let result = timeout(Duration::from_secs(5), test.await_closed())
            .await
            .expect("uploader should stop retrying on shutdown");
        assert!(result.is_err());
    }
}
