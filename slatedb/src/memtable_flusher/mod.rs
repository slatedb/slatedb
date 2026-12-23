//! Parallel L0 memtable flusher pipeline.
//!
//! Coordinates the flush of immutable memtables to L0 SSTs in object storage.
//! The pipeline consists of four components:
//! - **coordinator**: serializes explicit memtable freeze rounds on a flusher-owned task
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
use crate::dispatcher::{MessageHandler, MessageHandlerExecutor, Notifier};
use crate::error::SlateDBError;
use crate::manifest::store::FenceableManifest;
use crate::memtable_flusher::manifest_writer::ManifestWriter;
use crate::memtable_flusher::tracker::FlushTracker;
use crate::memtable_flusher::uploader::Uploader;
use crate::utils::{SafeSender, WatchableOnceCellReader};
use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use log::warn;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use tokio::runtime::Handle;
use tokio::sync::{oneshot, watch, Notify};
use uuid::Uuid;

const COORDINATOR_TASK_NAME: &str = "l0_flush_coordinator";
const TRACKER_TASK_NAME: &str = "l0_flush_tracker";

pub(crate) use tracker::TrackerMessage;

type TriggerFreezeFn = Box<dyn Fn() -> BoxFuture<'static, Result<u64, SlateDBError>> + Send + Sync>;

/// Flush request target exposed by the memtable flusher.
#[derive(Clone, Copy, Debug)]
pub(crate) enum FlushTarget {
    /// Wait until all currently known immutable memtables are durably flushed. Used
    /// for explicit `flush()` calls and checkpoint creation, where full durability
    /// is required before proceeding.
    All,
    /// Wait until all writes up to and including this sequence number are durable in L0.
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
#[derive(Clone, Debug, Default)]
struct CoalesceState {
    /// Incremented whenever a caller starts a new freeze round.
    started_round_id: u64,
    /// Incremented whenever the coordinator finishes a freeze round.
    completed_round_id: u64,
    /// True while the coordinator freezes the active memtable and flushes the WAL.
    freezing: bool,
    /// Highest sequence number covered by the current in-flight L0 flush round.
    in_flight_through_seq: u64,
    /// Error observed when a submitted `FlushRequest` fails or drops its reply channel.
    last_round_error: Option<(u64, SlateDBError)>,
    /// Terminal error once the coordinator fails, panics, or stops.
    closed: Option<SlateDBError>,
}

/// Command handled by [`FlushCoordinator`].
#[derive(Debug)]
enum CoordinatorMessage {
    /// Freeze the active memtable, flush the WAL, and submit a tracker flush request.
    StartRound(u64),
    /// The tracker or manifest writer failed or dropped the reply channel for a flush request.
    RoundRequestFailed { round_id: u64, err: SlateDBError },
}

type RoundFlushReceiver = oneshot::Receiver<Result<FlushResult, SlateDBError>>;
type RoundWatchEntry = (u64, RoundFlushReceiver);

/// Watches submitted `FlushRequest` reply channels so dropped senders (for example, from
/// failpoints or tracker panics) wake waiting callers without blocking Phase 2.
struct FlushRequestWatcher {
    pending_rounds: Arc<parking_lot::Mutex<Vec<RoundWatchEntry>>>,
    pending_notify: Arc<Notify>,
}

impl FlushRequestWatcher {
    fn new(
        pending_rounds: Arc<parking_lot::Mutex<Vec<RoundWatchEntry>>>,
        pending_notify: Arc<Notify>,
    ) -> Self {
        Self {
            pending_rounds,
            pending_notify,
        }
    }
}

#[async_trait]
impl Notifier<CoordinatorMessage> for FlushRequestWatcher {
    async fn notify(&mut self) -> CoordinatorMessage {
        loop {
            let notified = self.pending_notify.notified();
            tokio::pin!(notified);
            // Register before polling `pending_rounds` so we never miss a push notification.
            notified.as_mut().enable();
            let poll_pending = std::future::poll_fn(|cx| {
                let mut pending = self.pending_rounds.lock();
                let mut i = 0;
                while i < pending.len() {
                    match Pin::new(&mut pending[i].1).poll(cx) {
                        Poll::Ready(Ok(Ok(_))) => {
                            pending.swap_remove(i);
                        }
                        Poll::Ready(Ok(Err(err))) => {
                            let (round_id, _) = pending.swap_remove(i);
                            return Poll::Ready(CoordinatorMessage::RoundRequestFailed {
                                round_id,
                                err,
                            });
                        }
                        Poll::Ready(Err(recv_err)) => {
                            let (round_id, _) = pending.swap_remove(i);
                            return Poll::Ready(CoordinatorMessage::RoundRequestFailed {
                                round_id,
                                err: SlateDBError::ReadChannelError(recv_err),
                            });
                        }
                        Poll::Pending => {
                            i += 1;
                        }
                    }
                }
                Poll::Pending
            });
            tokio::select! {
                msg = poll_pending => return msg,
                _ = &mut notified => {}
            }
        }
    }
}

/// Releases freeze-round state when a coordinator round completes, fails, or panics.
struct CoordinatorFreezeGuard<'a> {
    coalesce_tx: &'a parking_lot::Mutex<watch::Sender<CoalesceState>>,
    closed_result: &'a WatchableOnceCellReader<Result<(), SlateDBError>>,
    round_id: u64,
    outcome: Option<Result<u64, SlateDBError>>,
}

impl<'a> CoordinatorFreezeGuard<'a> {
    fn new(
        coalesce_tx: &'a parking_lot::Mutex<watch::Sender<CoalesceState>>,
        closed_result: &'a WatchableOnceCellReader<Result<(), SlateDBError>>,
        round_id: u64,
    ) -> Self {
        Self {
            coalesce_tx,
            closed_result,
            round_id,
            outcome: None,
        }
    }

    fn complete(&mut self, through_seq: u64) {
        self.outcome = Some(Ok(through_seq));
    }

    fn fail(&mut self, err: SlateDBError) {
        self.outcome = Some(Err(err));
    }
}

impl Drop for CoordinatorFreezeGuard<'_> {
    fn drop(&mut self) {
        let outcome = self.outcome.take().unwrap_or_else(|| {
            let err = match self.closed_result.read() {
                Some(Err(db_err)) => db_err,
                Some(Ok(())) | None => {
                    SlateDBError::BackgroundTaskPanic(COORDINATOR_TASK_NAME.to_string())
                }
            };
            Err(err)
        });
        let round_id = self.round_id;
        let tx = self.coalesce_tx.lock();
        tx.send_modify(|state| {
            state.freezing = false;
            state.completed_round_id = state.completed_round_id.max(round_id);
            match outcome {
                Ok(seq) => {
                    state.in_flight_through_seq = state.in_flight_through_seq.max(seq);
                }
                Err(err) => {
                    // Any coordinator round error or panic stops the coordinator task.
                    // Record it immediately so no caller hits a closed channel before cleanup.
                    if state.closed.is_none() {
                        state.closed = Some(err);
                    }
                }
            }
        });
    }
}

/// Runs explicit memtable freeze rounds on a flusher-owned task so an unpolled or
/// cancelled caller future never stalls later flushes or `Db::close`.
struct FlushCoordinator {
    trigger_freeze: TriggerFreezeFn,
    messages_tx: SafeSender<TrackerMessage>,
    coalesce_tx: Arc<parking_lot::Mutex<watch::Sender<CoalesceState>>>,
    closed_result: WatchableOnceCellReader<Result<(), SlateDBError>>,
    pending_rounds: Arc<parking_lot::Mutex<Vec<RoundWatchEntry>>>,
    pending_notify: Arc<Notify>,
    last_error: Option<SlateDBError>,
}

impl FlushCoordinator {
    fn new(
        trigger_freeze: TriggerFreezeFn,
        messages_tx: SafeSender<TrackerMessage>,
        coalesce_tx: Arc<parking_lot::Mutex<watch::Sender<CoalesceState>>>,
        closed_result: WatchableOnceCellReader<Result<(), SlateDBError>>,
    ) -> Self {
        Self {
            trigger_freeze,
            messages_tx,
            coalesce_tx,
            closed_result,
            pending_rounds: Arc::new(parking_lot::Mutex::new(Vec::new())),
            pending_notify: Arc::new(Notify::new()),
            last_error: None,
        }
    }

    fn prefer_db_error(&self, err: SlateDBError) -> SlateDBError {
        match self.closed_result.read() {
            Some(Err(db_err)) => db_err,
            Some(Ok(())) | None => err,
        }
    }

    async fn run_round(&mut self, round_id: u64) -> Result<(), SlateDBError> {
        let mut guard =
            CoordinatorFreezeGuard::new(&self.coalesce_tx, &self.closed_result, round_id);
        let round_seq = match (self.trigger_freeze)().await {
            Ok(seq) => seq,
            Err(err) => {
                let effective_err = self.prefer_db_error(err);
                guard.fail(effective_err.clone());
                return Err(effective_err);
            }
        };
        let (tx, rx) = oneshot::channel();
        if let Err(err) = self.messages_tx.send(TrackerMessage::FlushRequest {
            target: FlushTarget::ThroughSeq(round_seq),
            sender: tx,
        }) {
            let effective_err = self.prefer_db_error(err);
            guard.fail(effective_err.clone());
            return Err(effective_err);
        }
        self.pending_rounds.lock().push((round_id, rx));
        self.pending_notify.notify_one();
        guard.complete(round_seq);
        Ok(())
    }

    fn record_round_request_failure(&self, round_id: u64, err: SlateDBError) {
        let effective_err = self.prefer_db_error(err);
        let tx = self.coalesce_tx.lock();
        tx.send_modify(|state| {
            if state.started_round_id == round_id {
                state.in_flight_through_seq = 0;
            }
            if state
                .last_round_error
                .as_ref()
                .is_none_or(|(prev_id, _)| round_id >= *prev_id)
            {
                state.last_round_error = Some((round_id, effective_err));
            }
        });
    }

    /// Drains ready non-`Closed` failures from pending `FlushRequest` receivers that
    /// `MessageDispatcher::run` did not poll before biased cancellation.
    fn drain_ready_round_failure(&self) -> Option<(u64, SlateDBError)> {
        let mut latest: Option<(u64, SlateDBError)> = None;
        let mut pending = self.pending_rounds.lock();
        for (round_id, rx) in pending.drain(..) {
            let round_err = match rx.now_or_never() {
                Some(Ok(Err(err))) if !matches!(err, SlateDBError::Closed) => Some(err),
                Some(Err(recv_err)) => Some(SlateDBError::ReadChannelError(recv_err)),
                _ => None,
            };
            if let Some(err) = round_err {
                if latest
                    .as_ref()
                    .is_none_or(|(prev_id, _)| round_id >= *prev_id)
                {
                    latest = Some((round_id, self.prefer_db_error(err)));
                }
            }
        }
        latest
    }
}

#[async_trait]
impl MessageHandler<CoordinatorMessage> for FlushCoordinator {
    fn notifiers(&mut self) -> Vec<Box<dyn Notifier<CoordinatorMessage>>> {
        vec![Box::new(FlushRequestWatcher::new(
            Arc::clone(&self.pending_rounds),
            Arc::clone(&self.pending_notify),
        ))]
    }

    async fn handle(&mut self, message: CoordinatorMessage) -> Result<(), SlateDBError> {
        match message {
            CoordinatorMessage::StartRound(round_id) => {
                match AssertUnwindSafe(self.run_round(round_id))
                    .catch_unwind()
                    .await
                {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(err)) => {
                        self.last_error = Some(err.clone());
                        Err(err)
                    }
                    Err(payload) => {
                        self.last_error = Some(SlateDBError::BackgroundTaskPanic(
                            COORDINATOR_TASK_NAME.to_string(),
                        ));
                        std::panic::resume_unwind(payload);
                    }
                }
            }
            CoordinatorMessage::RoundRequestFailed { round_id, err } => {
                self.record_round_request_failure(round_id, err);
                Ok(())
            }
        }
    }

    async fn cleanup(
        &mut self,
        mut messages: BoxStream<'async_trait, CoordinatorMessage>,
        result: Result<(), SlateDBError>,
    ) -> Result<(), SlateDBError> {
        let last_error = self.last_error.take();
        let drained_round_error = self.drain_ready_round_failure();
        let db_wide_error = result.as_ref().err().cloned();
        let err = match result {
            Err(err) => err,
            Ok(()) => last_error
                .or_else(|| drained_round_error.as_ref().map(|(_, err)| err.clone()))
                .unwrap_or(SlateDBError::Closed),
        };
        let mut max_round_id = None;
        while let Some(msg) = messages.next().await {
            if let CoordinatorMessage::StartRound(round_id) = msg {
                max_round_id = Some(max_round_id.map_or(round_id, |m: u64| m.max(round_id)));
            }
        }
        let tx = self.coalesce_tx.lock();
        tx.send_modify(|state| {
            let done_id = max_round_id
                .unwrap_or(state.started_round_id)
                .max(state.completed_round_id);
            state.freezing = false;
            state.completed_round_id = done_id;
            if let Some((round_id, round_err)) = drained_round_error {
                if state
                    .last_round_error
                    .as_ref()
                    .is_none_or(|(prev_id, _)| round_id >= *prev_id)
                {
                    state.last_round_error = Some((round_id, round_err));
                }
            }
            if let Some(db_err) = db_wide_error {
                // Preserve an earlier DB-wide fatal error over any secondary coordinator error.
                state.closed = Some(db_err);
            } else if state.closed.is_none() {
                state.closed = Some(err.clone());
            }
        });
        Ok(())
    }
}

/// Parallel L0 memtable flusher subsystem.
pub(crate) struct MemtableFlusher {
    messages_tx: SafeSender<TrackerMessage>,
    messages_rx: async_channel::Receiver<TrackerMessage>,
    round_tx: SafeSender<CoordinatorMessage>,
    round_rx: async_channel::Receiver<CoordinatorMessage>,
    progress_tx: parking_lot::Mutex<Option<watch::Sender<L0FlushProgress>>>,
    progress_rx: watch::Receiver<L0FlushProgress>,
    closed_result: WatchableOnceCellReader<Result<(), SlateDBError>>,
    coalesce_tx: Arc<parking_lot::Mutex<watch::Sender<CoalesceState>>>,
    coalesce_rx: watch::Receiver<CoalesceState>,
}

impl MemtableFlusher {
    /// Creates a new memtable flusher.
    /// Call [`start`](Self::start) to register background tasks with the executor.
    pub(crate) fn new(closed_result: &dyn ClosedResultWriter) -> Self {
        let closed_reader = closed_result.result_reader();
        let (messages_tx, messages_rx) = SafeSender::unbounded_channel(closed_reader.clone());
        let (round_tx, round_rx) = SafeSender::unbounded_channel(closed_reader.clone());
        let (progress_tx, progress_rx) = watch::channel(L0FlushProgress::default());
        let (coalesce_tx, coalesce_rx) = watch::channel(CoalesceState::default());
        Self {
            messages_tx,
            messages_rx,
            round_tx,
            round_rx,
            progress_tx: parking_lot::Mutex::new(Some(progress_tx)),
            progress_rx,
            closed_result: closed_reader,
            coalesce_tx: Arc::new(parking_lot::Mutex::new(coalesce_tx)),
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

        let inner_for_coordinator = Arc::clone(&inner);
        let trigger_freeze: TriggerFreezeFn = Box::new(move || {
            let inner = Arc::clone(&inner_for_coordinator);
            async move {
                Ok(inner
                    .request_batch_writer_flush(true)
                    .await?
                    .expect("freeze_memtable=true always returns through_seq"))
            }
            .boxed()
        });
        self.start_coordinator(trigger_freeze, executor, tokio_handle)?;

        let tracker = FlushTracker::new(inner, uploader, manifest_writer, l0_stall_tx);
        executor.add_handler(
            TRACKER_TASK_NAME.to_string(),
            Box::new(tracker),
            self.messages_rx.clone(),
            tokio_handle,
        )?;

        Ok(())
    }

    fn start_coordinator(
        &self,
        trigger_freeze: TriggerFreezeFn,
        executor: &MessageHandlerExecutor,
        tokio_handle: &Handle,
    ) -> Result<(), SlateDBError> {
        let coordinator = FlushCoordinator::new(
            trigger_freeze,
            self.messages_tx.clone(),
            Arc::clone(&self.coalesce_tx),
            self.closed_result.clone(),
        );
        executor.add_handler(
            COORDINATOR_TASK_NAME.to_string(),
            Box::new(coordinator),
            self.round_rx.clone(),
            tokio_handle,
        )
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
    /// freezing a memtable. Otherwise, the coordinator task runs one freeze and L0 flush round at
    /// a time while callers watch durable L0 progress until their `target_seq` is durable.
    /// Followers waiting behind an active L0 upload call `trigger_wal_flush` once so their
    /// writes do not delay WAL durability.
    pub(crate) async fn flush_memtables<B, BFut, W, WFut>(
        &self,
        target: FlushTarget,
        writer_barrier: B,
        trigger_wal_flush: W,
    ) -> Result<FlushResult, SlateDBError>
    where
        B: FnOnce() -> BFut,
        BFut: Future<Output = Result<u64, SlateDBError>>,
        W: FnOnce(u64) -> WFut,
        WFut: Future<Output = Result<(), SlateDBError>>,
    {
        let mut progress_rx = self.progress_rx.clone();
        if let Some(err) = progress_rx.borrow().closed.clone() {
            return Err(self.resolve_terminal_error(err, None));
        }

        let target_seq = match target {
            FlushTarget::All => writer_barrier()
                .await
                .map_err(|err| self.resolve_terminal_error(err, None))?,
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
                return Err(self.resolve_terminal_error(err, None));
            }
        }

        let mut coalesce_rx = self.coalesce_rx.clone();
        let mut trigger_wal_flush = Some(trigger_wal_flush);
        if let Some(err) = coalesce_rx.borrow_and_update().closed.clone() {
            return Err(self.resolve_terminal_error(err, None));
        }
        let mut own_round_id: Option<u64> = None;
        let mut active_round_id: Option<u64> = None;

        loop {
            let (durable_seq, progress_closed) = {
                let progress = progress_rx.borrow_and_update();
                (progress.durable_seq, progress.closed.clone())
            };
            if durable_seq >= target_seq {
                return Ok(FlushResult { durable_seq });
            }
            if let Some(err) = progress_closed {
                return Err(self
                    .await_terminal_error(err, &mut coalesce_rx, active_round_id)
                    .await);
            }

            let kick_wal = {
                let tx = self.coalesce_tx.lock();
                let state = coalesce_rx.borrow_and_update().clone();
                if let Some(err) = state.closed {
                    return Err(self.resolve_terminal_error(err, active_round_id));
                }
                if let (Some(round_id), Some((err_round_id, err))) =
                    (active_round_id, state.last_round_error)
                {
                    if err_round_id >= round_id {
                        return Err(self.resolve_terminal_error(err, active_round_id));
                    }
                }

                // For `ThroughSeq`, stop starting new freeze rounds once our freeze round
                // finishes. Still watch `coalesce_rx` so round errors and close wake us.
                let own_round_completed = own_round_id
                    .is_some_and(|id| !state.freezing && state.completed_round_id >= id);
                if own_round_completed && matches!(target, FlushTarget::ThroughSeq(_)) {
                    false
                } else if !state.freezing && durable_seq >= state.in_flight_through_seq {
                    let next_round_id = state.started_round_id + 1;
                    self.round_tx
                        .send(CoordinatorMessage::StartRound(next_round_id))
                        .map_err(|err| self.resolve_terminal_error(err, active_round_id))?;
                    tx.send_modify(|s| {
                        s.started_round_id = next_round_id;
                        s.freezing = true;
                    });
                    let _ = coalesce_rx.borrow_and_update();
                    own_round_id = Some(next_round_id);
                    active_round_id = Some(next_round_id);
                    // The coordinator round flushes the WAL as part of freezing.
                    trigger_wal_flush = None;
                    false
                } else {
                    if state.started_round_id > 0 {
                        active_round_id = Some(state.started_round_id);
                    }
                    !state.freezing
                        && target_seq > state.in_flight_through_seq
                        && trigger_wal_flush.is_some()
                }
            };

            if kick_wal {
                if let Some(wal_flush) = trigger_wal_flush.take() {
                    if let Err(err) = wal_flush(target_seq).await {
                        return Err(self
                            .await_terminal_error(err, &mut coalesce_rx, active_round_id)
                            .await);
                    }
                }
                continue;
            }
            tokio::select! {
                changed = progress_rx.changed() => {
                    if changed.is_err() {
                        return Err(self.await_terminal_error(
                            self.terminal_error(active_round_id),
                            &mut coalesce_rx,
                            active_round_id,
                        ).await);
                    }
                }
                changed = coalesce_rx.changed() => {
                    if changed.is_err() {
                        return Err(self.terminal_error(active_round_id));
                    }
                }
            }
        }
    }

    /// Waits for `FlushCoordinator` to publish its close state if `ManifestWriter` reported
    /// `Closed` first during `Db::close` while this caller's round was still active.
    async fn await_terminal_error(
        &self,
        err: SlateDBError,
        coalesce_rx: &mut watch::Receiver<CoalesceState>,
        active_round_id: Option<u64>,
    ) -> SlateDBError {
        let resolved = self.resolve_terminal_error(err, active_round_id);
        if matches!(resolved, SlateDBError::Closed) && active_round_id.is_some() {
            while coalesce_rx.borrow_and_update().closed.is_none() {
                if coalesce_rx.changed().await.is_err() {
                    break;
                }
            }
            return self.resolve_terminal_error(SlateDBError::Closed, active_round_id);
        }
        resolved
    }

    /// Prefers a non-`Closed` terminal error from either `ManifestWriter` or `FlushCoordinator`
    /// when a sibling task reports `Closed` during `Db::close`.
    fn resolve_terminal_error(
        &self,
        err: SlateDBError,
        active_round_id: Option<u64>,
    ) -> SlateDBError {
        if matches!(err, SlateDBError::Closed) {
            if let Some(progress_err) = self.progress_rx.borrow().closed.clone() {
                if !matches!(progress_err, SlateDBError::Closed) {
                    return progress_err;
                }
            }
            let coalesce = self.coalesce_rx.borrow();
            if let Some(coalesce_err) = coalesce.closed.clone() {
                if !matches!(coalesce_err, SlateDBError::Closed) {
                    return coalesce_err;
                }
            }
            if let (Some(round_id), Some((err_round_id, round_err))) =
                (active_round_id, coalesce.last_round_error.as_ref())
            {
                if *err_round_id >= round_id && !matches!(round_err, SlateDBError::Closed) {
                    return round_err.clone();
                }
            }
        }
        err
    }

    fn terminal_error(&self, active_round_id: Option<u64>) -> SlateDBError {
        let err = match self.closed_result.read() {
            Some(Err(err)) => err,
            Some(Ok(())) | None => SlateDBError::Closed,
        };
        self.resolve_terminal_error(err, active_round_id)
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
    /// here matters mainly for error shutdown: shutting down the coordinator,
    /// uploader, and manifest writer first ensures their final messages
    /// reach the tracker before it drains.
    pub(crate) async fn shutdown(executor: &MessageHandlerExecutor) {
        if let Err(e) = executor.shutdown_task(COORDINATOR_TASK_NAME).await {
            warn!("failed to shutdown l0 flush coordinator [error={:?}]", e);
        }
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
    use slatedb_common::clock::{DefaultSystemClock, SystemClock};
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::task::{Context, Poll};
    use std::time::Duration;
    use tokio::sync::Notify;
    use tokio::time::timeout;

    struct TestFlusherHarness {
        flusher: Arc<MemtableFlusher>,
        progress_tx: watch::Sender<L0FlushProgress>,
        closed_result: WatchableOnceCell<Result<(), SlateDBError>>,
        executor: MessageHandlerExecutor,
    }

    impl TestFlusherHarness {
        async fn shutdown(&self) {
            let _ = self.executor.shutdown_task(COORDINATOR_TASK_NAME).await;
        }
    }

    fn test_flusher_with_freezer<F, Fut>(trigger_freeze: F) -> TestFlusherHarness
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<u64, SlateDBError>> + Send + 'static,
    {
        let closed_result = WatchableOnceCell::new();
        let system_clock: Arc<dyn SystemClock> = Arc::new(DefaultSystemClock::new());
        let executor = MessageHandlerExecutor::new(
            Arc::new(closed_result.clone()) as Arc<dyn ClosedResultWriter>,
            system_clock,
        );
        let flusher = Arc::new(MemtableFlusher::new(&closed_result));
        let progress_tx = flusher
            .progress_tx
            .lock()
            .take()
            .expect("fresh flusher should own progress_tx");
        let trigger_freeze: TriggerFreezeFn = Box::new(move || trigger_freeze().boxed());
        flusher
            .start_coordinator(trigger_freeze, &executor, &Handle::current())
            .unwrap();
        executor.monitor_on(&Handle::current()).unwrap();
        TestFlusherHarness {
            flusher,
            progress_tx,
            closed_result,
            executor,
        }
    }

    async fn no_wal_flush(_target_seq: u64) -> Result<(), SlateDBError> {
        Ok(())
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
        let freeze_calls = Arc::new(AtomicUsize::new(0));
        let freeze_calls_clone = Arc::clone(&freeze_calls);
        let harness = test_flusher_with_freezer(move || {
            let calls = Arc::clone(&freeze_calls_clone);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(5)
            }
        });
        harness.progress_tx.send_modify(|p| p.durable_seq = 5);

        let wal_calls = Arc::new(AtomicUsize::new(0));
        let wal_calls_clone = Arc::clone(&wal_calls);
        let result = harness
            .flusher
            .flush_memtables(
                FlushTarget::All,
                || async { Ok(5) },
                move |_| async move {
                    wal_calls_clone.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
            )
            .await
            .unwrap();

        assert_eq!(result.durable_seq, 5);
        assert_eq!(freeze_calls.load(Ordering::SeqCst), 0);
        assert_eq!(wal_calls.load(Ordering::SeqCst), 0);
        assert!(harness.flusher.messages_rx.try_recv().is_err());
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_coalesces_concurrent_callers_into_one_follow_up_round() {
        let freeze_calls = Arc::new(AtomicUsize::new(0));
        let freeze_calls_clone = Arc::clone(&freeze_calls);
        let next_round_seq = Arc::new(AtomicU64::new(1));
        let next_round_seq_clone = Arc::clone(&next_round_seq);
        let harness = test_flusher_with_freezer(move || {
            let calls = Arc::clone(&freeze_calls_clone);
            let seq = Arc::clone(&next_round_seq_clone);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(seq.load(Ordering::SeqCst))
            }
        });

        // Round 1 leader freezes through seq 1.
        let flusher1 = Arc::clone(&harness.flusher);
        let leader1 = tokio::spawn(async move {
            flusher1
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, no_wal_flush)
                .await
        });

        let msg1 = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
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
        next_round_seq.store(5, Ordering::SeqCst);
        let mut followers = Vec::new();
        for seq in 2..=5u64 {
            let f = Arc::clone(&harness.flusher);
            followers.push(tokio::spawn(async move {
                f.flush_memtables(
                    FlushTarget::All,
                    move || async move { Ok(seq) },
                    no_wal_flush,
                )
                .await
            }));
        }

        // Wait until all four followers subscribe to coalesce state (1 stored + 1 leader + 4).
        wait_for_coalesce_receivers(&harness.flusher, 6).await;
        assert_eq!(freeze_calls.load(Ordering::SeqCst), 1);

        // Finish Round 1. Exactly one follow-up round runs for seq 5.
        harness.progress_tx.send_modify(|p| p.durable_seq = 1);
        let _ = sender1.send(Ok(FlushResult { durable_seq: 1 }));
        assert_eq!(leader1.await.unwrap().unwrap().durable_seq, 1);

        let msg2 = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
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

        harness.progress_tx.send_modify(|p| p.durable_seq = 5);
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
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_durable_caller_not_blocked_by_later_round() {
        let phase1_entered = Arc::new(Notify::new());
        let phase1_release = Arc::new(Notify::new());
        let entered = Arc::clone(&phase1_entered);
        let release = Arc::clone(&phase1_release);
        let harness = test_flusher_with_freezer(move || {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            async move {
                entered.notify_one();
                release.notified().await;
                Ok(3)
            }
        });
        harness.progress_tx.send_modify(|p| p.durable_seq = 2);

        // Start a Round 2 caller for seq 3 and pause the coordinator in Phase 1.
        let flusher_leader = Arc::clone(&harness.flusher);
        let round2 = tokio::spawn(async move {
            flusher_leader
                .flush_memtables(FlushTarget::All, || async { Ok(3) }, no_wal_flush)
                .await
        });
        timeout(Duration::from_secs(5), phase1_entered.notified())
            .await
            .unwrap();

        // Caller targeting seq 2 completes immediately even while Round 2 holds Phase 1.
        let fast = timeout(
            Duration::from_secs(2),
            harness.flusher.flush_memtables(
                FlushTarget::All,
                || async { Ok(2) },
                |_| async { panic!("already durable caller must not flush WAL") },
            ),
        )
        .await
        .expect("already-durable caller was head-of-line blocked")
        .unwrap();
        assert_eq!(fast.durable_seq, 2);

        // Also verify while Round 2 is in Phase 2 (uploading L0).
        phase1_release.notify_one();
        let msg = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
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
            while harness.flusher.coalesce_rx.borrow().freezing {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let fast_phase2 = timeout(
            Duration::from_secs(2),
            harness.flusher.flush_memtables(
                FlushTarget::All,
                || async { Ok(2) },
                |_| async { panic!("already durable caller must not flush WAL") },
            ),
        )
        .await
        .expect("already-durable caller was head-of-line blocked in phase 2")
        .unwrap();
        assert_eq!(fast_phase2.durable_seq, 2);

        harness.progress_tx.send_modify(|p| p.durable_seq = 3);
        let _ = sender.send(Ok(FlushResult { durable_seq: 3 }));
        assert_eq!(round2.await.unwrap().unwrap().durable_seq, 3);
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_phase1_cancellation_still_completes_round() {
        let phase1_entered = Arc::new(Notify::new());
        let phase1_release = Arc::new(Notify::new());
        let freeze_calls = Arc::new(AtomicUsize::new(0));
        let entered = Arc::clone(&phase1_entered);
        let release = Arc::clone(&phase1_release);
        let calls = Arc::clone(&freeze_calls);
        let harness = test_flusher_with_freezer(move || {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            let calls = Arc::clone(&calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                entered.notify_one();
                release.notified().await;
                Ok(2)
            }
        });

        let flusher1 = Arc::clone(&harness.flusher);
        let leader = tokio::spawn(async move {
            flusher1
                .flush_memtables(FlushTarget::All, || async { Ok(2) }, no_wal_flush)
                .await
        });
        timeout(Duration::from_secs(5), phase1_entered.notified())
            .await
            .unwrap();

        let flusher2 = Arc::clone(&harness.flusher);
        let follower = tokio::spawn(async move {
            flusher2
                .flush_memtables(FlushTarget::All, || async { Ok(2) }, no_wal_flush)
                .await
        });
        wait_for_coalesce_receivers(&harness.flusher, 3).await;

        // Abort the initiating caller during Phase 1. The coordinator still finishes the round.
        leader.abort();
        let _ = leader.await;
        phase1_release.notify_one();

        let msg = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
            .await
            .expect("coordinator did not dispatch FlushRequest after caller cancellation")
            .unwrap();
        let sender = match msg {
            TrackerMessage::FlushRequest {
                target: FlushTarget::ThroughSeq(2),
                sender,
            } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };

        harness.progress_tx.send_modify(|p| p.durable_seq = 2);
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
        assert_eq!(freeze_calls.load(Ordering::SeqCst), 1);
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_unpolled_leader_does_not_block_later_flushes() {
        let phase1_entered = Arc::new(Notify::new());
        let phase1_release = Arc::new(Notify::new());
        let round_seq = Arc::new(AtomicU64::new(1));
        let entered = Arc::clone(&phase1_entered);
        let release = Arc::clone(&phase1_release);
        let seq = Arc::clone(&round_seq);
        let harness = test_flusher_with_freezer(move || {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            let seq = Arc::clone(&seq);
            async move {
                let current = seq.load(Ordering::SeqCst);
                if current == 1 {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(current)
            }
        });

        // Pin the leader future, poll it once to trigger Round 1, then never poll or drop it.
        let mut stalled_leader = Box::pin(harness.flusher.flush_memtables(
            FlushTarget::All,
            || async { Ok(1) },
            no_wal_flush,
        ));
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(
            Pin::as_mut(&mut stalled_leader).poll(&mut cx),
            Poll::Pending
        ));

        timeout(Duration::from_secs(5), phase1_entered.notified())
            .await
            .unwrap();
        assert!(harness.flusher.coalesce_rx.borrow().freezing);

        // Release Round 1 while `stalled_leader` stays alive and unpolled.
        phase1_release.notify_one();
        let msg1 = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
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
        harness.progress_tx.send_modify(|p| p.durable_seq = 1);

        // A second caller targeting seq 2 must start Round 2 and succeed while `stalled_leader`
        // is still alive and unpolled.
        round_seq.store(2, Ordering::SeqCst);
        let flusher2 = Arc::clone(&harness.flusher);
        let caller2 = tokio::spawn(async move {
            flusher2
                .flush_memtables(FlushTarget::All, || async { Ok(2) }, no_wal_flush)
                .await
        });

        let msg2 = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
            .await
            .expect("second caller deadlocked behind unpolled leader future")
            .unwrap();
        let _sender2 = match msg2 {
            TrackerMessage::FlushRequest {
                target: FlushTarget::ThroughSeq(2),
                sender,
            } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };
        harness.progress_tx.send_modify(|p| p.durable_seq = 2);

        let res2 = timeout(Duration::from_secs(5), caller2)
            .await
            .expect("second caller timed out")
            .unwrap()
            .unwrap();
        assert_eq!(res2.durable_seq, 2);

        // Keep `stalled_leader` alive until after caller2 completes.
        drop(stalled_leader);
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_phase2_cancellation_still_advances_followers() {
        let harness = test_flusher_with_freezer(|| async { Ok(1) });
        let flusher1 = Arc::clone(&harness.flusher);
        let leader = tokio::spawn(async move {
            flusher1
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, no_wal_flush)
                .await
        });

        let msg1 = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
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

        let flusher2 = Arc::clone(&harness.flusher);
        let follower = tokio::spawn(async move {
            flusher2
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, no_wal_flush)
                .await
        });
        wait_for_coalesce_receivers(&harness.flusher, 3).await;

        // Abort leader in Phase 2 after the coordinator dispatches FlushRequest.
        leader.abort();
        let _ = leader.await;

        // ManifestWriter still publishes durable progress, waking the follower cleanly.
        harness.progress_tx.send_modify(|p| p.durable_seq = 1);
        assert_eq!(
            timeout(Duration::from_secs(5), follower)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .durable_seq,
            1
        );
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_propagates_terminal_error_and_dropped_progress_tx() {
        // Case 1: ManifestWriter publishes a terminal error in `progress.closed`.
        let harness = test_flusher_with_freezer(|| async { Ok(1) });
        let flusher1 = Arc::clone(&harness.flusher);
        let leader = tokio::spawn(async move {
            flusher1
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, no_wal_flush)
                .await
        });
        let msg = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let sender = match msg {
            TrackerMessage::FlushRequest { sender, .. } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };
        let flusher2 = Arc::clone(&harness.flusher);
        let follower = tokio::spawn(async move {
            flusher2
                .flush_memtables(FlushTarget::All, || async { Ok(2) }, no_wal_flush)
                .await
        });
        wait_for_coalesce_receivers(&harness.flusher, 3).await;

        harness
            .progress_tx
            .send_modify(|p| p.closed = Some(SlateDBError::Fenced));
        let _ = sender.send(Err(SlateDBError::Fenced));
        assert!(matches!(leader.await.unwrap(), Err(SlateDBError::Fenced)));
        assert!(matches!(
            timeout(Duration::from_secs(5), follower)
                .await
                .unwrap()
                .unwrap(),
            Err(SlateDBError::Fenced)
        ));
        harness.shutdown().await;

        // Case 2: progress_tx drops without setting `progress.closed`. Callers read
        // `closed_result` via `terminal_error()`.
        let harness = test_flusher_with_freezer(|| async { Ok(1) });
        let flusher1 = Arc::clone(&harness.flusher);
        let _leader = tokio::spawn(async move {
            flusher1
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, no_wal_flush)
                .await
        });
        let _msg = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let flusher2 = Arc::clone(&harness.flusher);
        let follower = tokio::spawn(async move {
            flusher2
                .flush_memtables(FlushTarget::All, || async { Ok(2) }, no_wal_flush)
                .await
        });
        wait_for_coalesce_receivers(&harness.flusher, 3).await;

        harness
            .closed_result
            .write_result(Err(SlateDBError::Fenced));
        drop(harness.progress_tx);
        assert!(matches!(
            timeout(Duration::from_secs(5), follower)
                .await
                .unwrap()
                .unwrap(),
            Err(SlateDBError::Fenced)
        ));
        let _ = harness.executor.shutdown_task(COORDINATOR_TASK_NAME).await;
    }

    #[tokio::test]
    async fn test_flush_memtables_through_seq_above_frozen_does_not_poison_coalesce_state() {
        let freeze_calls = Arc::new(AtomicUsize::new(0));
        let next_round_seq = Arc::new(AtomicU64::new(1));
        let calls = Arc::clone(&freeze_calls);
        let seq = Arc::clone(&next_round_seq);
        let harness = test_flusher_with_freezer(move || {
            let calls = Arc::clone(&calls);
            let seq = Arc::clone(&seq);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(seq.load(Ordering::SeqCst))
            }
        });

        // Caller A asks for ThroughSeq(10) while only seq 1 exists in the memtable.
        let flusher_a = Arc::clone(&harness.flusher);
        let caller_a = tokio::spawn(async move {
            flusher_a
                .flush_memtables(
                    FlushTarget::ThroughSeq(10),
                    || async { Ok(1) },
                    no_wal_flush,
                )
                .await
        });
        let msg_a = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let _sender_a = match msg_a {
            TrackerMessage::FlushRequest {
                target: FlushTarget::ThroughSeq(1),
                sender,
            } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };

        // Seq 1 retires while Caller A is still alive. Caller A must not spin empty freezes.
        harness.progress_tx.send_modify(|p| p.durable_seq = 1);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(freeze_calls.load(Ordering::SeqCst), 1);
        assert!(harness.flusher.messages_rx.try_recv().is_err());

        caller_a.abort();
        let _ = caller_a.await;

        // Caller B flushes seq 2 cleanly without deadlocking.
        next_round_seq.store(2, Ordering::SeqCst);
        let flusher_b = Arc::clone(&harness.flusher);
        let caller_b = tokio::spawn(async move {
            flusher_b
                .flush_memtables(FlushTarget::All, || async { Ok(2) }, no_wal_flush)
                .await
        });
        let msg_b = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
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

        harness.progress_tx.send_modify(|p| p.durable_seq = 2);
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
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_follower_triggers_wal_flush_when_beyond_in_flight_round() {
        let next_round_seq = Arc::new(AtomicU64::new(1));
        let seq = Arc::clone(&next_round_seq);
        let harness = test_flusher_with_freezer(move || {
            let seq = Arc::clone(&seq);
            async move { Ok(seq.load(Ordering::SeqCst)) }
        });

        // Round 1 freezes seq 1 and enters Phase 2.
        let flusher1 = Arc::clone(&harness.flusher);
        let leader1 = tokio::spawn(async move {
            flusher1
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, no_wal_flush)
                .await
        });
        let _msg1 = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        timeout(Duration::from_secs(5), async {
            while harness.flusher.coalesce_rx.borrow().freezing {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // Follower covered by Round 1 (target_seq = 1) skips WAL flush.
        let covered_wal_calls = Arc::new(AtomicUsize::new(0));
        let covered_calls = Arc::clone(&covered_wal_calls);
        let flusher_covered = Arc::clone(&harness.flusher);
        let covered_follower = tokio::spawn(async move {
            flusher_covered
                .flush_memtables(
                    FlushTarget::All,
                    || async { Ok(1) },
                    move |_| async move {
                        covered_calls.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    },
                )
                .await
        });

        // Follower targeting seq 2 (> in_flight_through_seq 1) triggers WAL flush once.
        let wal_kicked = Arc::new(Notify::new());
        let wal_kicked_seq = Arc::new(AtomicU64::new(0));
        let wal_calls = Arc::new(AtomicUsize::new(0));
        let kicked = Arc::clone(&wal_kicked);
        let kicked_seq = Arc::clone(&wal_kicked_seq);
        let calls = Arc::clone(&wal_calls);
        let flusher_uncovered = Arc::clone(&harness.flusher);
        let uncovered_follower = tokio::spawn(async move {
            flusher_uncovered
                .flush_memtables(
                    FlushTarget::All,
                    || async { Ok(2) },
                    move |target_seq| async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        kicked_seq.store(target_seq, Ordering::SeqCst);
                        kicked.notify_one();
                        Ok(())
                    },
                )
                .await
        });

        timeout(Duration::from_secs(5), wal_kicked.notified())
            .await
            .expect("follower did not trigger WAL flush while waiting behind L0 round");
        assert_eq!(wal_kicked_seq.load(Ordering::SeqCst), 2);
        assert_eq!(wal_calls.load(Ordering::SeqCst), 1);

        // Complete Round 1 and Round 2.
        next_round_seq.store(2, Ordering::SeqCst);
        harness.progress_tx.send_modify(|p| p.durable_seq = 1);
        assert_eq!(leader1.await.unwrap().unwrap().durable_seq, 1);
        assert_eq!(covered_follower.await.unwrap().unwrap().durable_seq, 1);
        assert_eq!(covered_wal_calls.load(Ordering::SeqCst), 0);

        let _msg2 = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        harness.progress_tx.send_modify(|p| p.durable_seq = 2);
        assert_eq!(uncovered_follower.await.unwrap().unwrap().durable_seq, 2);
        assert_eq!(wal_calls.load(Ordering::SeqCst), 1);
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_leader_returns_at_target_seq_before_higher_round_seq() {
        let freeze_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&freeze_calls);
        let harness = test_flusher_with_freezer(move || {
            let calls = Arc::clone(&calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(5)
            }
        });

        // Leader targets seq 2, while freeze captures up to round_seq 5.
        let flusher1 = Arc::clone(&harness.flusher);
        let leader = tokio::spawn(async move {
            flusher1
                .flush_memtables(FlushTarget::ThroughSeq(2), || async { Ok(2) }, no_wal_flush)
                .await
        });
        let msg = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            msg,
            TrackerMessage::FlushRequest {
                target: FlushTarget::ThroughSeq(5),
                ..
            }
        ));

        // Wait until coordinator publishes `in_flight_through_seq = 5`.
        timeout(Duration::from_secs(5), async {
            while harness.flusher.coalesce_rx.borrow().freezing {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // A follower targets seq 5 and coalesces onto the same round.
        let flusher2 = Arc::clone(&harness.flusher);
        let follower = tokio::spawn(async move {
            flusher2
                .flush_memtables(FlushTarget::All, || async { Ok(5) }, no_wal_flush)
                .await
        });
        wait_for_coalesce_receivers(&harness.flusher, 3).await;

        // Only imm_1 (seq 2) commits so far. Leader must return immediately without waiting for 5.
        harness.progress_tx.send_modify(|p| p.durable_seq = 2);
        let leader_res = timeout(Duration::from_secs(2), leader)
            .await
            .expect("leader stayed blocked waiting for round_seq 5 instead of target_seq 2")
            .unwrap()
            .unwrap();
        assert_eq!(leader_res.durable_seq, 2);

        // Follower still waits for seq 5 without triggering another freeze.
        assert_eq!(freeze_calls.load(Ordering::SeqCst), 1);
        harness.progress_tx.send_modify(|p| p.durable_seq = 5);
        let follower_res = timeout(Duration::from_secs(2), follower)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(follower_res.durable_seq, 5);
        assert_eq!(freeze_calls.load(Ordering::SeqCst), 1);
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_coordinator_panic_during_close_surfaces_panic() {
        let harness = test_flusher_with_freezer(|| async {
            panic!("simulated coordinator panic during close");
        });
        // Simulate `Db::close` recording `Ok(())` before the final flush.
        harness.closed_result.write_result(Ok(()));

        let err = timeout(
            Duration::from_secs(5),
            harness
                .flusher
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, no_wal_flush),
        )
        .await
        .expect("caller timed out after coordinator panic")
        .expect_err("caller should receive panic error");
        assert!(
            matches!(err, SlateDBError::BackgroundTaskPanic(ref task) if task == COORDINATOR_TASK_NAME),
            "expected BackgroundTaskPanic for coordinator, got: {err:?}"
        );
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_prefers_manifest_writer_error_over_closed_during_close() {
        let harness = test_flusher_with_freezer(|| async { Ok(1) });
        // Simulate `Db::close` writing `Ok(())`, then ManifestWriter panicking and TaskMonitor
        // cancelling the coordinator and batch writer with `Closed`.
        harness.closed_result.write_result(Ok(()));
        let panic_err = SlateDBError::BackgroundTaskPanic("l0_manifest_writer".to_string());

        // Case 1: `writer_barrier` returns `Closed` right after ManifestWriter records a panic.
        let progress_tx = harness.progress_tx.clone();
        let panic_err_clone = panic_err.clone();
        let err = harness
            .flusher
            .flush_memtables(
                FlushTarget::All,
                move || async move {
                    progress_tx.send_modify(|p| p.closed = Some(panic_err_clone));
                    Err(SlateDBError::Closed)
                },
                no_wal_flush,
            )
            .await
            .expect_err("expected manifest writer panic instead of Closed");
        assert!(
            matches!(err, SlateDBError::BackgroundTaskPanic(ref task) if task == "l0_manifest_writer"),
            "expected BackgroundTaskPanic, got: {err:?}"
        );

        // Case 2: Coordinator closes with `Closed` while a caller is inside `writer_barrier`,
        // right as ManifestWriter publishes `BackgroundTaskPanic`.
        let harness2 = test_flusher_with_freezer(|| async { Ok(1) });
        harness2.closed_result.write_result(Ok(()));
        let progress_tx2 = harness2.progress_tx.clone();
        let panic_err2 = panic_err.clone();
        let coordinator_closed = Arc::new(Notify::new());
        let closed_notify = Arc::clone(&coordinator_closed);
        let barrier_entered = Arc::new(Notify::new());
        let entered_notify = Arc::clone(&barrier_entered);
        let flusher2 = Arc::clone(&harness2.flusher);
        let caller = tokio::spawn(async move {
            flusher2
                .flush_memtables(
                    FlushTarget::All,
                    move || async move {
                        entered_notify.notify_one();
                        closed_notify.notified().await;
                        Ok(1)
                    },
                    no_wal_flush,
                )
                .await
        });
        timeout(Duration::from_secs(5), barrier_entered.notified())
            .await
            .unwrap();
        harness2.shutdown().await;
        progress_tx2.send_modify(|p| p.closed = Some(panic_err2));
        coordinator_closed.notify_one();
        let err = timeout(Duration::from_secs(5), caller)
            .await
            .unwrap()
            .unwrap()
            .expect_err("expected manifest writer panic instead of Closed");
        assert!(
            matches!(err, SlateDBError::BackgroundTaskPanic(ref task) if task == "l0_manifest_writer"),
            "expected BackgroundTaskPanic, got: {err:?}"
        );
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_prefers_coordinator_error_over_progress_closed_during_close() {
        let phase1_entered = Arc::new(Notify::new());
        let phase1_release = Arc::new(Notify::new());
        let entered = Arc::clone(&phase1_entered);
        let release = Arc::clone(&phase1_release);
        let harness = test_flusher_with_freezer(move || {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            async move {
                entered.notify_one();
                release.notified().await;
                Err(SlateDBError::InvalidDBState)
            }
        });
        harness.closed_result.write_result(Ok(()));

        // Caller starts Round 1. Coordinator fails with `InvalidDBState`, then ManifestWriter
        // (cancelled by TaskMonitor with `Ok(())`) publishes `progress.closed = Some(Closed)`
        // before the caller wakes.
        let flusher = Arc::clone(&harness.flusher);
        let caller = tokio::spawn(async move {
            flusher
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, no_wal_flush)
                .await
        });
        timeout(Duration::from_secs(5), phase1_entered.notified())
            .await
            .unwrap();
        // Publish `progress.closed = Some(Closed)` right after releasing the coordinator failure.
        phase1_release.notify_one();
        timeout(Duration::from_secs(5), async {
            while harness.flusher.coalesce_rx.borrow().closed.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        harness
            .progress_tx
            .send_modify(|p| p.closed = Some(SlateDBError::Closed));

        let err = timeout(Duration::from_secs(5), caller)
            .await
            .unwrap()
            .unwrap()
            .expect_err("expected coordinator error instead of Closed");
        assert!(
            matches!(err, SlateDBError::InvalidDBState),
            "expected InvalidDBState, got: {err:?}"
        );

        // A subsequent caller entering after both `progress.closed = Some(Closed)` and
        // `coalesce.closed = Some(InvalidDBState)` must also see `InvalidDBState`.
        let err2 = harness
            .flusher
            .flush_memtables(FlushTarget::All, || async { Ok(1) }, no_wal_flush)
            .await
            .expect_err("expected coordinator error instead of Closed");
        assert!(
            matches!(err2, SlateDBError::InvalidDBState),
            "expected InvalidDBState, got: {err2:?}"
        );
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_reports_dropped_flush_request_sender() {
        let next_round_seq = Arc::new(AtomicU64::new(1));
        let seq = Arc::clone(&next_round_seq);
        let harness = test_flusher_with_freezer(move || {
            let seq = Arc::clone(&seq);
            async move { Ok(seq.load(Ordering::SeqCst)) }
        });

        let flusher1 = Arc::clone(&harness.flusher);
        let caller1 = tokio::spawn(async move {
            flusher1
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, no_wal_flush)
                .await
        });
        let msg1 = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        // Simulate `FlushTracker` dropping `sender` early (e.g., `flush-memtable-to-l0` return).
        drop(msg1);

        let err = timeout(Duration::from_secs(5), caller1)
            .await
            .expect("caller hung after FlushRequest sender was dropped")
            .unwrap()
            .expect_err("expected ReadChannelError when FlushRequest sender is dropped");
        assert!(
            matches!(err, SlateDBError::ReadChannelError(_)),
            "expected ReadChannelError, got: {err:?}"
        );

        // Once the failpoint is cleared, a subsequent flush round must succeed cleanly.
        next_round_seq.store(2, Ordering::SeqCst);
        let flusher2 = Arc::clone(&harness.flusher);
        let caller2 = tokio::spawn(async move {
            flusher2
                .flush_memtables(FlushTarget::All, || async { Ok(2) }, no_wal_flush)
                .await
        });
        let msg2 = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
            .await
            .expect("second caller blocked after prior dropped FlushRequest")
            .unwrap();
        let sender2 = match msg2 {
            TrackerMessage::FlushRequest {
                target: FlushTarget::ThroughSeq(2),
                sender,
            } => sender,
            other => panic!("unexpected tracker message: {other:?}"),
        };
        harness.progress_tx.send_modify(|p| p.durable_seq = 2);
        let _ = sender2.send(Ok(FlushResult { durable_seq: 2 }));
        assert_eq!(
            timeout(Duration::from_secs(5), caller2)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .durable_seq,
            2
        );
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_through_seq_reports_dropped_flush_request_sender() {
        let harness = test_flusher_with_freezer(|| async { Ok(1) });
        let flusher = Arc::clone(&harness.flusher);
        let caller = tokio::spawn(async move {
            flusher
                .flush_memtables(FlushTarget::ThroughSeq(1), || async { Ok(1) }, no_wal_flush)
                .await
        });

        let msg = timeout(Duration::from_secs(5), harness.flusher.messages_rx.recv())
            .await
            .unwrap()
            .unwrap();
        // Wait until Round 1 finishes Phase 1 so `ThroughSeq` enters its post-freeze wait path.
        timeout(Duration::from_secs(5), async {
            while harness.flusher.coalesce_rx.borrow().freezing
                || harness.flusher.coalesce_rx.borrow().completed_round_id < 1
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tokio::task::yield_now().await;

        // Dropping the FlushRequest sender must wake the ThroughSeq caller with ReadChannelError.
        drop(msg);
        let err = timeout(Duration::from_secs(5), caller)
            .await
            .expect("ThroughSeq caller hung after FlushRequest sender dropped")
            .unwrap()
            .expect_err("expected ReadChannelError");
        assert!(
            matches!(err, SlateDBError::ReadChannelError(_)),
            "expected ReadChannelError, got: {err:?}"
        );
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_memtables_waits_for_active_coordinator_round_when_progress_closed() {
        let phase1_entered = Arc::new(Notify::new());
        let phase1_release = Arc::new(Notify::new());
        let entered = Arc::clone(&phase1_entered);
        let release = Arc::clone(&phase1_release);
        let harness = test_flusher_with_freezer(move || {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            async move {
                entered.notify_one();
                release.notified().await;
                Err(SlateDBError::InvalidDBState)
            }
        });
        harness.closed_result.write_result(Ok(()));

        let flusher = Arc::clone(&harness.flusher);
        let caller = tokio::spawn(async move {
            flusher
                .flush_memtables(FlushTarget::All, || async { Ok(1) }, no_wal_flush)
                .await
        });
        timeout(Duration::from_secs(5), phase1_entered.notified())
            .await
            .unwrap();

        // Simulate ManifestWriter::cleanup publishing `Closed` BEFORE the coordinator wakes and
        // publishes its real error.
        harness
            .progress_tx
            .send_modify(|p| p.closed = Some(SlateDBError::Closed));
        tokio::time::sleep(Duration::from_millis(20)).await;
        phase1_release.notify_one();

        let err = timeout(Duration::from_secs(5), caller)
            .await
            .unwrap()
            .unwrap()
            .expect_err("expected coordinator error instead of Closed");
        assert!(
            matches!(err, SlateDBError::InvalidDBState),
            "expected InvalidDBState, got: {err:?}"
        );
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_flush_coordinator_cleanup_drains_failed_flush_request() {
        let closed_result = WatchableOnceCell::new();
        closed_result.write_result(Ok(()));
        let (messages_tx, _messages_rx) =
            SafeSender::unbounded_channel(closed_result.result_reader());
        let (coalesce_tx, coalesce_rx) = watch::channel(CoalesceState {
            started_round_id: 1,
            completed_round_id: 1,
            freezing: false,
            in_flight_through_seq: 1,
            last_round_error: None,
            closed: None,
        });
        let mut coordinator = FlushCoordinator::new(
            Box::new(|| async { Ok(1) }.boxed()),
            messages_tx,
            Arc::new(parking_lot::Mutex::new(coalesce_tx)),
            closed_result.result_reader(),
        );
        let (tx, rx) = oneshot::channel();
        coordinator.pending_rounds.lock().push((1, rx));
        // Simulate FlushTracker sending a panic error right as TaskMonitor cancels coordinator.
        let _ = tx.send(Err(SlateDBError::BackgroundTaskPanic(
            TRACKER_TASK_NAME.to_string(),
        )));

        coordinator
            .cleanup(Box::pin(futures::stream::empty()), Ok(()))
            .await
            .unwrap();
        let state = coalesce_rx.borrow().clone();
        assert!(
            matches!(
                state.closed,
                Some(SlateDBError::BackgroundTaskPanic(ref task)) if task == TRACKER_TASK_NAME
            ),
            "expected tracker panic in coordinator closed state, got: {:?}",
            state.closed
        );
    }
}
