//! Parallel L0 memtable flusher pipeline.
//!
//! Coordinates the flush of immutable memtables to L0 SSTs in object storage.
//! The pipeline consists of three components:
//! - **tracker**: event loop for flush requests, dispatch, and waiter tracking
//! - **uploader**: parallel worker pool for SST build and upload
//! - **manifest_writer**: ordered manifest retirement and checkpoint creation

mod manifest_writer;
mod tracker;
mod uploader;

pub(crate) use manifest_writer::FlushResult;
#[cfg(test)]
pub(crate) use tracker::{FLUSH_REQUEST_COUNT, L0_FLUSH_COUNT, MANIFEST_REFRESH_COUNT};

use crate::checkpoint::{
    checkpoint_outcome_unknown, CheckpointHandle, CheckpointLifecycle, CheckpointRequest,
};
use crate::config::CheckpointOptions;
use crate::db::DbInner;
use crate::db_status::ClosedResultWriter;
use crate::dispatcher::MessageHandlerExecutor;
use crate::error::SlateDBError;
use crate::manifest::store::FenceableManifest;
use crate::memtable_flusher::manifest_writer::ManifestWriter;
use crate::memtable_flusher::tracker::FlushTracker;
use crate::memtable_flusher::uploader::Uploader;
use crate::utils::{SafeSender, WatchableOnceCellReader};
use log::warn;
use std::future::Future;
use std::sync::Arc;
use tokio::runtime::Handle;
use tokio::sync::{oneshot, watch};
use uuid::Uuid;

const TRACKER_TASK_NAME: &str = "l0_flush_tracker";

pub(crate) use tracker::TrackerMessage;

/// Flush request target exposed by the memtable flusher.
#[derive(Clone, Copy, Debug)]
pub(crate) enum FlushTarget {
    /// Wait until all currently known immutable memtables are durably flushed. Used
    /// for explicit `flush()` calls and checkpoint creation, where full durability
    /// is required before proceeding.
    All,
    /// Wait until durable L0 progress reaches at least this sequence number (inclusive).
    ThroughSeq(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CheckpointCursor {
    pub(crate) seq: u64,
    pub(crate) wal_file: Option<u64>,
}

/// Durable L0 progress published by [`ManifestWriter`].
#[derive(Clone, Debug, Default)]
pub(super) struct L0FlushProgress {
    /// Highest sequence number durably written to the manifest as L0.
    pub(super) durable_seq: u64,
    /// Terminal error once the manifest writer stops.
    pub(super) closed: Option<SlateDBError>,
}

/// Coalescing state for explicit memtable flush rounds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct CoalesceState {
    /// True while one leader freezes the active memtable and flushes the WAL.
    freezing: bool,
    /// Highest sequence number covered by the current in-flight L0 flush round.
    in_flight_through_seq: u64,
}

/// Releases leader ownership if Phase 1 exits early or after Phase 2 starts.
struct FreezeGuard<'a> {
    coalesce_tx: &'a parking_lot::Mutex<watch::Sender<CoalesceState>>,
    completed_seq: Option<u64>,
}

impl<'a> FreezeGuard<'a> {
    fn new(coalesce_tx: &'a parking_lot::Mutex<watch::Sender<CoalesceState>>) -> Self {
        Self {
            coalesce_tx,
            completed_seq: None,
        }
    }

    fn complete(&mut self, through_seq: u64) {
        self.completed_seq = Some(through_seq);
    }
}

impl Drop for FreezeGuard<'_> {
    fn drop(&mut self) {
        let tx = self.coalesce_tx.lock();
        let completed_seq = self.completed_seq;
        tx.send_modify(|state| {
            state.freezing = false;
            if let Some(seq) = completed_seq {
                state.in_flight_through_seq = state.in_flight_through_seq.max(seq);
            }
        });
    }
}

/// Parallel L0 memtable flusher subsystem.
pub(crate) struct MemtableFlusher {
    messages_tx: SafeSender<TrackerMessage>,
    messages_rx: async_channel::Receiver<TrackerMessage>,
    progress_tx: parking_lot::Mutex<Option<watch::Sender<L0FlushProgress>>>,
    progress_rx: watch::Receiver<L0FlushProgress>,
    closed_result: WatchableOnceCellReader<Result<(), SlateDBError>>,
    coalesce_tx: parking_lot::Mutex<watch::Sender<CoalesceState>>,
    coalesce_rx: watch::Receiver<CoalesceState>,
}

impl MemtableFlusher {
    /// Creates a new memtable flusher.
    /// Call [`start`](Self::start) to register background tasks with the executor.
    pub(crate) fn new(closed_result: &dyn ClosedResultWriter) -> Self {
        let closed_reader = closed_result.result_reader();
        let (messages_tx, messages_rx) = SafeSender::unbounded_channel(closed_reader.clone());
        let (progress_tx, progress_rx) = watch::channel(L0FlushProgress::default());
        let (coalesce_tx, coalesce_rx) = watch::channel(CoalesceState::default());
        Self {
            messages_tx,
            messages_rx,
            progress_tx: parking_lot::Mutex::new(Some(progress_tx)),
            progress_rx,
            closed_result: closed_reader,
            coalesce_tx: parking_lot::Mutex::new(coalesce_tx),
            coalesce_rx,
        }
    }

    pub(crate) fn start(
        &self,
        inner: Arc<DbInner>,
        manifest: FenceableManifest,
        tokio_handle: &Handle,
        executor: &MessageHandlerExecutor,
        closed_result: &dyn ClosedResultWriter,
    ) -> Result<(), SlateDBError> {
        let uploader = Uploader::start(
            Arc::clone(&inner),
            closed_result,
            self.messages_tx.clone(),
            executor,
            tokio_handle,
        )?;

        let progress_tx = self
            .progress_tx
            .lock()
            .take()
            .expect("memtable flusher already started");
        let (l0_stall_tx, l0_stall_rx) = watch::channel(0);
        let manifest_writer = ManifestWriter::start(
            Arc::clone(&inner),
            manifest,
            inner.settings.manifest_poll_interval,
            closed_result,
            executor,
            tokio_handle,
            self.messages_tx.clone(),
            l0_stall_rx,
            progress_tx,
        )?;

        let tracker = FlushTracker::new(inner, uploader, manifest_writer, l0_stall_tx);
        executor.add_handler(
            TRACKER_TASK_NAME.to_string(),
            Box::new(tracker),
            self.messages_rx.clone(),
            tokio_handle,
        )?;

        Ok(())
    }

    /// Enqueues a manifest refresh and waits until it completes.
    pub(crate) async fn refresh_manifest(&self) -> Result<(), SlateDBError> {
        let (tx, rx) = oneshot::channel();
        self.messages_tx
            .send(TrackerMessage::PollManifest { sender: tx })?;
        rx.await.map_err(SlateDBError::ReadChannelError)?
    }

    /// Processes one flush request using the requested target.
    #[cfg(test)]
    pub(crate) async fn flush(&self, target: FlushTarget) -> Result<FlushResult, SlateDBError> {
        let (tx, rx) = oneshot::channel();
        self.messages_tx
            .send(TrackerMessage::FlushRequest { target, sender: tx })?;
        rx.await.map_err(SlateDBError::ReadChannelError)?
    }

    /// Coordinates overlapping memtable flushes so at most one explicit freeze and L0 flush
    /// round runs at a time.
    ///
    /// For [`FlushTarget::All`], the caller runs `writer_barrier` to capture the highest sequence
    /// written to memory or L0. If L0 already includes that sequence, the caller returns without
    /// freezing a memtable. Otherwise, one leader calls `trigger_freeze` and submits a bounded
    /// flush request. Other callers watch durable L0 progress until their target is durable.
    pub(crate) async fn flush_memtables<B, BFut, F, FFut>(
        &self,
        target: FlushTarget,
        writer_barrier: B,
        trigger_freeze: F,
    ) -> Result<FlushResult, SlateDBError>
    where
        B: FnOnce() -> BFut,
        BFut: Future<Output = Result<u64, SlateDBError>>,
        F: FnOnce() -> FFut,
        FFut: Future<Output = Result<u64, SlateDBError>>,
    {
        let mut progress_rx = self.progress_rx.clone();
        if let Some(err) = progress_rx.borrow().closed.clone() {
            return Err(err);
        }

        let target_seq = match target {
            FlushTarget::All => writer_barrier().await?,
            FlushTarget::ThroughSeq(seq) => seq,
        };

        // Fast path: avoid subscribing to coalesce state when L0 already covers `target_seq`.
        {
            let progress = progress_rx.borrow_and_update();
            if progress.durable_seq >= target_seq {
                return Ok(FlushResult {
                    durable_seq: progress.durable_seq,
                });
            }
            if let Some(err) = progress.closed.clone() {
                return Err(err);
            }
        }

        let mut coalesce_rx = self.coalesce_rx.clone();

        loop {
            let durable_seq = {
                let progress = progress_rx.borrow_and_update();
                if progress.durable_seq >= target_seq {
                    return Ok(FlushResult {
                        durable_seq: progress.durable_seq,
                    });
                }
                if let Some(err) = progress.closed.clone() {
                    return Err(err);
                }
                progress.durable_seq
            };

            let maybe_guard = {
                let tx = self.coalesce_tx.lock();
                let state = *coalesce_rx.borrow_and_update();
                if !state.freezing && durable_seq >= state.in_flight_through_seq {
                    tx.send_modify(|s| s.freezing = true);
                    Some(FreezeGuard::new(&self.coalesce_tx))
                } else {
                    None
                }
            };

            if let Some(mut guard) = maybe_guard {
                let round_seq = trigger_freeze().await?;
                let wait_seq = target_seq.max(round_seq);

                let (tx, rx) = oneshot::channel();
                self.messages_tx.send(TrackerMessage::FlushRequest {
                    target: FlushTarget::ThroughSeq(wait_seq),
                    sender: tx,
                })?;

                // Only record sequences actually frozen into immutable memtables or L0 so an
                // unverified `ThroughSeq` target above `round_seq` cannot poison later rounds.
                guard.complete(round_seq);
                drop(guard);

                return rx.await.map_err(SlateDBError::ReadChannelError)?;
            }

            tokio::select! {
                changed = progress_rx.changed() => {
                    if changed.is_err() {
                        return Err(self.terminal_error());
                    }
                }
                changed = coalesce_rx.changed() => {
                    if changed.is_err() {
                        return Err(self.terminal_error());
                    }
                }
            }
        }
    }

    fn terminal_error(&self) -> SlateDBError {
        match self.closed_result.read() {
            Some(Err(err)) => err,
            Some(Ok(())) | None => SlateDBError::Closed,
        }
    }

    /// Notifies the flusher that a memtable may have been frozen.
    /// Triggers reconcile and dispatch without waiting for a result.
    pub(crate) fn notify_memtable_frozen(&self) -> Result<(), SlateDBError> {
        self.messages_tx.send(TrackerMessage::MemtableFrozen)
    }

    pub(crate) async fn begin_checkpoint(
        &self,
        id: Uuid,
        floor: Option<CheckpointCursor>,
        wait_for_l0: bool,
        options: CheckpointOptions,
    ) -> Result<CheckpointHandle, SlateDBError> {
        let (lifecycle, result_rx, ready_rx) = CheckpointLifecycle::new();
        let request = CheckpointRequest {
            id,
            floor,
            wait_for_l0,
            lifecycle,
        };
        self.messages_tx
            .send(TrackerMessage::CheckpointRequest { options, request })?;
        ready_rx
            .await
            .map_err(|_| checkpoint_outcome_unknown(id))??;
        Ok(CheckpointHandle::new(id, result_rx))
    }

    #[cfg(test)]
    pub(crate) async fn create_checkpoint(
        &self,
        floor: Option<CheckpointCursor>,
        wait_for_l0: bool,
        options: CheckpointOptions,
    ) -> Result<crate::checkpoint::CheckpointCreateResult, SlateDBError> {
        self.begin_checkpoint(Uuid::new_v4(), floor, wait_for_l0, options)
            .await?
            .wait_inner()
            .await
    }

    /// Closes the flusher and its subsystems via the executor.
    /// On clean shutdown, the caller is expected to have already flushed
    /// (via `Db::flush`), so the pipeline should be idle. The ordering
    /// here matters mainly for error shutdown: shutting down the uploader
    /// and manifest writer first ensures their final completion messages
    /// reach the tracker before it drains.
    pub(crate) async fn shutdown(executor: &MessageHandlerExecutor) {
        Uploader::shutdown(executor).await;
        ManifestWriter::shutdown(executor).await;
        if let Err(e) = executor.shutdown_task(TRACKER_TASK_NAME).await {
            warn!("failed to shutdown l0 flush tracker [error={:?}]", e);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::WatchableOnceCell;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::Notify;
    use tokio::time::timeout;

    fn test_flusher() -> (
        Arc<MemtableFlusher>,
        watch::Sender<L0FlushProgress>,
        WatchableOnceCell<Result<(), SlateDBError>>,
    ) {
        let closed_result = WatchableOnceCell::new();
        let flusher = Arc::new(MemtableFlusher::new(&closed_result));
        let progress_tx = flusher
            .progress_tx
            .lock()
            .take()
            .expect("fresh flusher should own progress_tx");
        (flusher, progress_tx, closed_result)
    }

    async fn wait_for_coalesce_receivers(flusher: &MemtableFlusher, expected: usize) {
        timeout(Duration::from_secs(5), async {
            while flusher.coalesce_tx.lock().receiver_count() < expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("timed out waiting for followers to subscribe to coalesce state");
        tokio::task::yield_now().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_returns_immediately_when_already_durable() {
        let (flusher, progress_tx, _closed) = test_flusher();
        progress_tx.send_modify(|p| p.durable_seq = 5);
        let freeze_calls = Arc::new(AtomicUsize::new(0));
        let freeze_calls_clone = Arc::clone(&freeze_calls);

        let result = flusher
            .flush_memtables(
                FlushTarget::All,
                || async { Ok(5) },
                move || async move {
                    freeze_calls_clone.fetch_add(1, Ordering::SeqCst);
                    Ok(5)
                },
            )
            .await
            .unwrap();

        assert_eq!(result.durable_seq, 5);
        assert_eq!(freeze_calls.load(Ordering::SeqCst), 0);
        assert!(flusher.messages_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_flush_memtables_coalesces_concurrent_callers_into_one_follow_up_round() {
        let (flusher, progress_tx, _closed) = test_flusher();
        let freeze_calls = Arc::new(AtomicUsize::new(0));

        // Round 1 leader freezes through seq 1.
        let flusher1 = Arc::clone(&flusher);
        let freeze1 = Arc::clone(&freeze_calls);
        let leader1 = tokio::spawn(async move {
            flusher1
                .flush_memtables(
                    FlushTarget::All,
                    || async { Ok(1) },
                    move || async move {
                        freeze1.fetch_add(1, Ordering::SeqCst);
                        Ok(1)
                    },
                )
                .await
        });

        let msg1 = timeout(Duration::from_secs(5), flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let sender1 = match msg1 {
            TrackerMessage::FlushRequest {
                target: FlushTarget::ThroughSeq(1),
                sender,
            } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };

        // Four callers arrive while Round 1 is in flight for seqs 2..=5.
        let mut followers = Vec::new();
        for seq in 2..=5u64 {
            let f = Arc::clone(&flusher);
            let calls = Arc::clone(&freeze_calls);
            followers.push(tokio::spawn(async move {
                f.flush_memtables(
                    FlushTarget::All,
                    move || async move { Ok(seq) },
                    move || async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Ok(5)
                    },
                )
                .await
            }));
        }

        // Wait until all four followers subscribe to coalesce state (1 stored + 1 leader + 4).
        wait_for_coalesce_receivers(&flusher, 6).await;
        assert_eq!(freeze_calls.load(Ordering::SeqCst), 1);

        // Finish Round 1. Exactly one follower becomes leader for Round 2 through seq 5.
        progress_tx.send_modify(|p| p.durable_seq = 1);
        let _ = sender1.send(Ok(FlushResult { durable_seq: 1 }));
        assert_eq!(leader1.await.unwrap().unwrap().durable_seq, 1);

        let msg2 = timeout(Duration::from_secs(5), flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let sender2 = match msg2 {
            TrackerMessage::FlushRequest {
                target: FlushTarget::ThroughSeq(5),
                sender,
            } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };

        progress_tx.send_modify(|p| p.durable_seq = 5);
        let _ = sender2.send(Ok(FlushResult { durable_seq: 5 }));

        for handle in followers {
            let res = timeout(Duration::from_secs(5), handle)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(res.durable_seq, 5);
        }
        assert_eq!(freeze_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_flush_memtables_durable_caller_not_blocked_by_later_round() {
        let (flusher, progress_tx, _closed) = test_flusher();
        progress_tx.send_modify(|p| p.durable_seq = 2);

        // Start a Round 2 leader for seq 3 and pause it inside Phase 1 (`trigger_freeze`).
        let phase1_entered = Arc::new(Notify::new());
        let phase1_release = Arc::new(Notify::new());
        let flusher_leader = Arc::clone(&flusher);
        let entered = Arc::clone(&phase1_entered);
        let release = Arc::clone(&phase1_release);
        let round2 = tokio::spawn(async move {
            flusher_leader
                .flush_memtables(
                    FlushTarget::All,
                    || async { Ok(3) },
                    move || async move {
                        entered.notify_one();
                        release.notified().await;
                        Ok(3)
                    },
                )
                .await
        });
        timeout(Duration::from_secs(5), phase1_entered.notified())
            .await
            .unwrap();

        // Caller targeting seq 2 completes immediately even while Round 2 holds Phase 1.
        let fast = timeout(
            Duration::from_secs(2),
            flusher.flush_memtables(
                FlushTarget::All,
                || async { Ok(2) },
                || async { panic!("already durable caller must not trigger freeze") },
            ),
        )
        .await
        .expect("already-durable caller was head-of-line blocked")
        .unwrap();
        assert_eq!(fast.durable_seq, 2);

        // Also verify while Round 2 is in Phase 2 (uploading L0).
        phase1_release.notify_one();
        let msg = timeout(Duration::from_secs(5), flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let sender = match msg {
            TrackerMessage::FlushRequest {
                target: FlushTarget::ThroughSeq(3),
                sender,
            } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };
        timeout(Duration::from_secs(5), async {
            while flusher.coalesce_rx.borrow().freezing {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let fast_phase2 = timeout(
            Duration::from_secs(2),
            flusher.flush_memtables(
                FlushTarget::All,
                || async { Ok(2) },
                || async { panic!("already durable caller must not trigger freeze") },
            ),
        )
        .await
        .expect("already-durable caller was head-of-line blocked in phase 2")
        .unwrap();
        assert_eq!(fast_phase2.durable_seq, 2);

        progress_tx.send_modify(|p| p.durable_seq = 3);
        let _ = sender.send(Ok(FlushResult { durable_seq: 3 }));
        assert_eq!(round2.await.unwrap().unwrap().durable_seq, 3);
    }

    #[tokio::test]
    async fn test_flush_memtables_phase1_cancellation_releases_leadership() {
        let (flusher, progress_tx, _closed) = test_flusher();
        let phase1_entered = Arc::new(Notify::new());
        let entered = Arc::clone(&phase1_entered);
        let flusher1 = Arc::clone(&flusher);

        let leader = tokio::spawn(async move {
            flusher1
                .flush_memtables(
                    FlushTarget::All,
                    || async { Ok(2) },
                    move || async move {
                        entered.notify_one();
                        std::future::pending::<Result<u64, SlateDBError>>().await
                    },
                )
                .await
        });
        timeout(Duration::from_secs(5), phase1_entered.notified())
            .await
            .unwrap();

        let flusher2 = Arc::clone(&flusher);
        let follower = tokio::spawn(async move {
            flusher2
                .flush_memtables(FlushTarget::All, || async { Ok(2) }, || async { Ok(2) })
                .await
        });
        // Wait until follower enters the wait loop (1 stored + 1 leader + 1 follower).
        wait_for_coalesce_receivers(&flusher, 3).await;

        // Cancel leader during Phase 1. FreezeGuard clears `freezing` so follower promotes.
        leader.abort();
        let _ = leader.await;

        let msg = timeout(Duration::from_secs(5), flusher.messages_rx.recv())
            .await
            .expect("follower did not take leadership after Phase 1 cancellation")
            .unwrap();
        let sender = match msg {
            TrackerMessage::FlushRequest {
                target: FlushTarget::ThroughSeq(2),
                sender,
            } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };

        progress_tx.send_modify(|p| p.durable_seq = 2);
        let _ = sender.send(Ok(FlushResult { durable_seq: 2 }));
        assert_eq!(
            timeout(Duration::from_secs(5), follower)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .durable_seq,
            2
        );
    }

    #[tokio::test]
    async fn test_flush_memtables_phase2_cancellation_still_advances_followers() {
        let (flusher, progress_tx, _closed) = test_flusher();
        let flusher1 = Arc::clone(&flusher);
        let leader = tokio::spawn(async move {
            flusher1
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, || async { Ok(1) })
                .await
        });

        let msg1 = timeout(Duration::from_secs(5), flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let _sender1 = match msg1 {
            TrackerMessage::FlushRequest {
                target: FlushTarget::ThroughSeq(1),
                sender,
            } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };

        let flusher2 = Arc::clone(&flusher);
        let follower = tokio::spawn(async move {
            flusher2
                .flush_memtables(
                    FlushTarget::All,
                    || async { Ok(1) },
                    || async { panic!("follower covered by Round 1 must not freeze") },
                )
                .await
        });
        // Wait until follower enters the wait loop (1 stored + 1 leader + 1 follower).
        wait_for_coalesce_receivers(&flusher, 3).await;

        // Abort leader in Phase 2 after it dispatches FlushRequest.
        leader.abort();
        let _ = leader.await;

        // ManifestWriter still publishes durable progress, waking the follower cleanly.
        progress_tx.send_modify(|p| p.durable_seq = 1);
        assert_eq!(
            timeout(Duration::from_secs(5), follower)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .durable_seq,
            1
        );
    }

    #[tokio::test]
    async fn test_flush_memtables_propagates_terminal_error_and_dropped_progress_tx() {
        // Case 1: ManifestWriter publishes a terminal error in `progress.closed`.
        let (flusher, progress_tx, _closed) = test_flusher();
        let flusher1 = Arc::clone(&flusher);
        let leader = tokio::spawn(async move {
            flusher1
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, || async { Ok(1) })
                .await
        });
        let msg = timeout(Duration::from_secs(5), flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let sender = match msg {
            TrackerMessage::FlushRequest { sender, .. } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };
        let flusher2 = Arc::clone(&flusher);
        let follower = tokio::spawn(async move {
            flusher2
                .flush_memtables(FlushTarget::All, || async { Ok(2) }, || async { Ok(2) })
                .await
        });
        wait_for_coalesce_receivers(&flusher, 3).await;

        progress_tx.send_modify(|p| p.closed = Some(SlateDBError::Fenced));
        let _ = sender.send(Err(SlateDBError::Fenced));
        assert!(matches!(leader.await.unwrap(), Err(SlateDBError::Fenced)));
        assert!(matches!(
            timeout(Duration::from_secs(5), follower)
                .await
                .unwrap()
                .unwrap(),
            Err(SlateDBError::Fenced)
        ));

        // Case 2: progress_tx drops after a panic. Follower reads closed_result instead.
        let (flusher, progress_tx, closed) = test_flusher();
        let flusher1 = Arc::clone(&flusher);
        let _leader = tokio::spawn(async move {
            flusher1
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, || async { Ok(1) })
                .await
        });
        let _msg = timeout(Duration::from_secs(5), flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let flusher2 = Arc::clone(&flusher);
        let follower = tokio::spawn(async move {
            flusher2
                .flush_memtables(FlushTarget::All, || async { Ok(2) }, || async { Ok(2) })
                .await
        });
        wait_for_coalesce_receivers(&flusher, 3).await;

        closed.write_result(Err(SlateDBError::Fenced));
        drop(progress_tx);
        assert!(matches!(
            timeout(Duration::from_secs(5), follower)
                .await
                .unwrap()
                .unwrap(),
            Err(SlateDBError::Fenced)
        ));
    }

    #[tokio::test]
    async fn test_flush_memtables_through_seq_above_frozen_does_not_poison_coalesce_state() {
        let (flusher, progress_tx, _closed) = test_flusher();

        // Caller A asks for ThroughSeq(10) while only seq 1 exists in the memtable.
        let flusher_a = Arc::clone(&flusher);
        let caller_a = tokio::spawn(async move {
            flusher_a
                .flush_memtables(
                    FlushTarget::ThroughSeq(10),
                    || async { Ok(1) },
                    || async { Ok(1) },
                )
                .await
        });
        let msg_a = timeout(Duration::from_secs(5), flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let _sender_a = match msg_a {
            TrackerMessage::FlushRequest {
                target: FlushTarget::ThroughSeq(10),
                sender,
            } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };

        // Seq 1 retires and Caller A cancels. Coalesce state must not stay stuck at 10.
        progress_tx.send_modify(|p| p.durable_seq = 1);
        caller_a.abort();
        let _ = caller_a.await;

        // Caller B flushes seq 2 cleanly without deadlocking.
        let flusher_b = Arc::clone(&flusher);
        let caller_b = tokio::spawn(async move {
            flusher_b
                .flush_memtables(FlushTarget::All, || async { Ok(2) }, || async { Ok(2) })
                .await
        });
        let msg_b = timeout(Duration::from_secs(5), flusher.messages_rx.recv())
            .await
            .expect("caller B deadlocked behind poisoned in_flight_through_seq")
            .unwrap();
        let sender_b = match msg_b {
            TrackerMessage::FlushRequest {
                target: FlushTarget::ThroughSeq(2),
                sender,
            } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };

        progress_tx.send_modify(|p| p.durable_seq = 2);
        let _ = sender_b.send(Ok(FlushResult { durable_seq: 2 }));
        assert_eq!(
            timeout(Duration::from_secs(5), caller_b)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .durable_seq,
            2
        );
    }
}
