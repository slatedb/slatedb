use std::collections::VecDeque;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use std::time::Duration;

use self::stats::WalBufferStats;
use crate::dispatcher::{MessageHandler, MessageHandlerExecutor, MessageTickerDef};
use crate::error::SlateDBError;
use crate::types::RowEntry;
use crate::utils::SafeSender;
use crate::utils::{format_bytes_si, WatchableOnceCellReader};
use crate::wal;
use crate::wal::{FlushResultFuture, WalError, WalEvent, WalFlushResult, WalStatus, WalWriter};
use async_trait::async_trait;
use futures::{stream::BoxStream, FutureExt, StreamExt};
use log::{error, trace, warn};
use slatedb_common::metrics::MetricsRecorderHelper;
use tokio::{runtime::Handle, sync::watch};
use tracing::instrument;

use super::store::WalTableStore;

pub(crate) const WAL_BUFFER_TASK_NAME: &str = "wal_writer";

/// [`SlateDbWalWriter`] buffers write operations in memory before flushing them to persistent storage.
/// The flush operation only targets Remote storage right now, later we can add an option to flush to local
/// storage.
///
/// It maintains a `current_wal` buffer for active writes and a queue of immutable WALs pending flush.
///
/// By default, it offers a best-effort durability guarantee based on:
///
/// - `max_wal_size`: Flushes when `max_wal_size` bytes is exceeded
/// - `max_flush_interval`: Flushes after `max_flush_interval` elapses, if set
/// - `max_wal_flushes_before_l0_flush`: Requests a memtable flush when this many WAL files have
///   been flushed since the latest memtable replay point
///
/// For strict durability requirements on synchronous writes, use [`SlateDbWalWriter::flush()`] to explicitly
/// trigger a flush operation and await the result. This will flush ALL the in memory WALs (including the
/// current WAL) to remote storage.
///
/// The manager is thread-safe and can be safely shared across multiple threads.
///
/// Please note:
///
/// - the size limit (`max_wal_size`) is a soft threshold. WAL entries within a single write batch are
///   guaranteed to be written atomically to the same WAL file.
/// - Fatal errors during flush operations are stored internally and propagated to all subsequent
///   operations. The manager becomes unusable after encountering a fatal error.
pub(crate) struct SlateDbWalWriter {
    inner: Arc<parking_lot::RwLock<SlateDbWalWriterInner>>,
    stats: Arc<WalBufferStats>,
    table_store: Arc<WalTableStore>,
    max_wal_bytes_size: usize,
    max_wal_flushes_before_l0_flush: u64,
    /// Broadcasts durable WAL progress and terminal close reasons to flush waiters.
    flush_progress_tx: watch::Sender<WalFlushProgress>,
    /// task executor for the background worker.
    task_executor: Arc<MessageHandlerExecutor>,
}

struct SlateDbWalWriterInner {
    current_wal: WalBuffer,
    /// When the current WAL is ready to be flushed, it'll be moved to the `immutable_wals`.
    /// The flusher will try flush all the immutable wals to remote storage.
    immutable_wals: VecDeque<(u64, Arc<WalBuffer>)>,
    /// The next wal id that will be generated
    next_wal_id: u64,
    /// True after a caller queues `FreezeAndFlush` and before the worker freezes `current_wal`.
    freeze_and_flush_queued: bool,
    /// Highest sequence number appended to the WAL.
    last_appended_seq: Option<u64>,
    /// The flusher will update the last_flushed_wal_id and last_flushed_seq when the flush is done.
    last_flushed_wal_id: u64,
    /// The last seq that was flushed to the WAL. This value will be None until the first flush.
    last_flushed_seq: Option<u64>,
    /// Set to Some with error reason if the flush task has exited
    flush_task_exited_reason: Option<WalError>,
    /// The channel to send the flush work to the background worker.
    flush_tx: SafeSender<WalFlushWork>,
}

/// Durable WAL progress shared with flush waiters.
#[derive(Clone, Debug)]
struct WalFlushProgress {
    /// Highest WAL file ID persisted to object storage.
    last_flushed_wal_id: u64,
    /// Highest sequence number persisted to object storage, or `None` before the first flush.
    last_flushed_seq: Option<u64>,
    /// Terminal reason when the WAL closes or fails.
    closed_reason: Option<WalError>,
}

/// Stores entries to the write-ahead log (WAL) in memory.
///
/// In contrast to the [`KVTable`], the `WalBuffer` does not sort the entries according to the key,
/// but keeps the order in which the entries were added.
/// The assumption is that the entries are added in order of the sequence number to the WAL.
/// Ordering by sequence number is sufficient for replaying entries from the WAL in case of a
/// failure.
/// Since the `WalBuffer` does not maintain the order by key it saves some CPU cycles compared to
/// a [`KVTable`].
struct WalBuffer {
    /// queue for the entries
    entries: VecDeque<RowEntry>,
    /// Sequence number of the most recent entry added to this WAL buffer.
    last_seq: Option<u64>,
    /// size of the entries that has been added to the WAL buffer in bytes
    entries_size: usize,
}

/// An iterator over entries in a WalBuffer.
struct WalBufferIterator {
    /// The entries to iterate over (owned).
    entries: std::vec::IntoIter<RowEntry>,
}

impl SlateDbWalWriter {
    pub(crate) async fn start_new(
        closed_result_reader: WatchableOnceCellReader<Result<(), SlateDBError>>,
        recorder: &MetricsRecorderHelper,
        last_flushed_wal_id: u64,
        writer_epoch: u64,
        table_store: Arc<WalTableStore>,
        max_wal_bytes_size: usize,
        max_wal_flushes_before_l0_flush: u64,
        max_flush_interval: Option<Duration>,
        task_executor: Arc<MessageHandlerExecutor>,
    ) -> Result<Self, SlateDBError> {
        let current_wal = WalBuffer::new();
        let immutable_wals = VecDeque::new();
        let (flush_tx, flush_rx) = SafeSender::unbounded_channel(closed_result_reader);
        let (flush_progress_tx, _) = watch::channel(WalFlushProgress {
            last_flushed_wal_id,
            last_flushed_seq: None,
            closed_reason: None,
        });
        let inner = SlateDbWalWriterInner {
            current_wal,
            immutable_wals,
            freeze_and_flush_queued: false,
            last_appended_seq: None,
            last_flushed_wal_id,
            next_wal_id: last_flushed_wal_id + 1,
            last_flushed_seq: None,
            flush_task_exited_reason: None,
            flush_tx,
        };
        let inner = Arc::new(parking_lot::RwLock::new(inner));
        let stats = Arc::new(WalBufferStats::new(recorder));
        let wal_flush_handler = WalFlushHandler {
            max_flush_interval,
            writer_epoch,
            inner: inner.clone(),
            table_store: table_store.clone(),
            stats: stats.clone(),
            flush_progress_tx: flush_progress_tx.clone(),
            flush_error: None,
            listener: None,
        };
        task_executor.add_handler(
            WAL_BUFFER_TASK_NAME.to_string(),
            Box::new(wal_flush_handler),
            flush_rx,
            &Handle::current(),
        )?;
        Ok(Self {
            inner,
            stats,
            table_store,
            max_wal_bytes_size,
            max_wal_flushes_before_l0_flush,
            flush_progress_tx,
            task_executor,
        })
    }

    /// Waits until `is_satisfied` holds or the WAL closes.
    fn wait_for_progress(
        mut progress_rx: watch::Receiver<WalFlushProgress>,
        is_satisfied: impl Fn(&WalFlushProgress) -> bool + Send + Sync + 'static,
    ) -> FlushResultFuture {
        async move {
            // Suspend until the target becomes durable or the WAL closes.
            let result = progress_rx
                .wait_for(|progress| is_satisfied(progress) || progress.closed_reason.is_some())
                .await;
            match result {
                // Return Ok if durability arrived before the caller polled a later close.
                Ok(progress) if is_satisfied(&progress) => Ok(()),
                // Return the close or flush error when the WAL closes before durability.
                Ok(progress) => Err(progress.closed_reason.clone().unwrap_or(WalError::Closed)),
                // Treat a dropped watch sender as a closed WAL.
                Err(_) => Err(WalError::Closed),
            }
        }
        .boxed()
    }
}

#[async_trait]
impl WalWriter for SlateDbWalWriter {
    fn status(&self) -> Result<WalStatus, WalStatus> {
        self.inner.read().status(&self.table_store)
    }

    /// Append row entries to the current WAL. Returns a watcher for durability notification.
    async fn append(&mut self, entries: &[RowEntry]) -> Result<(), WalError> {
        let (queued, estimated_bytes) = {
            let mut inner = self.inner.write();
            inner.append(entries)?;
            inner.maybe_trigger_flush(&self.table_store, self.max_wal_bytes_size)?
        };
        if queued {
            self.stats.flush_requests.increment(1);
        }
        self.stats.estimated_bytes.set(estimated_bytes as i64);
        Ok(())
    }

    fn should_flush_memtable(&self, replay_after_wal_id: u64) -> bool {
        let last_flushed_wal_id = self.inner.read().last_flushed_wal_id;
        let Some(wal_id_gap) = last_flushed_wal_id.checked_sub(replay_after_wal_id) else {
            return false;
        };
        wal_id_gap >= self.max_wal_flushes_before_l0_flush
    }

    fn observer(&self) -> Box<dyn wal::WalObserver> {
        Box::new(SlateDbWalObserver {
            inner: self.inner.clone(),
            table_store: self.table_store.clone(),
        })
    }

    async fn flush(&mut self) -> Result<WalFlushResult, WalError> {
        self.stats.flush_requests.increment(1);
        let wal_id = {
            let mut inner = self.inner.write();
            inner.check_exited()?;
            // Queue `FlushFrozen` before freezing so a send failure leaves WAL state unchanged.
            if !inner.current_wal.is_empty() && !inner.freeze_and_flush_queued {
                inner.send_flush_msg(WalFlushWork::FlushFrozen)?;
            }
            inner.freeze_current_wal()
        };
        // Read published progress (updated after `notify_listener`) so callers never observe
        // completion before `WalEvent::WalFlushed` updates `DbStatus::durable_seq`.
        if wal_id <= self.flush_progress_tx.borrow().last_flushed_wal_id {
            return Ok(WalFlushResult {
                wal_id,
                completion: async { Ok(()) }.boxed(),
            });
        }
        Ok(WalFlushResult {
            wal_id,
            completion: Self::wait_for_progress(self.flush_progress_tx.subscribe(), move |p| {
                p.last_flushed_wal_id >= wal_id
            }),
        })
    }

    async fn request_flush(&mut self) -> Result<FlushResultFuture, WalError> {
        self.stats.flush_requests.increment(1);
        let target_seq = {
            let mut inner = self.inner.write();
            inner.check_exited()?;
            let Some(target_seq) = inner.last_appended_seq else {
                return Ok(async { Ok(()) }.boxed());
            };
            // Queue one `FreezeAndFlush` when `current_wal` has rows and no message waits in the
            // queue. When `current_wal` is empty, `immutable_wals` already holds `target_seq`.
            if !inner.current_wal.is_empty() {
                inner.queue_freeze_and_flush()?;
            }
            target_seq
        };
        // Read published progress (updated after `notify_listener`) for the fast path.
        if self
            .flush_progress_tx
            .borrow()
            .last_flushed_seq
            .is_some_and(|seq| seq >= target_seq)
        {
            return Ok(async { Ok(()) }.boxed());
        }
        Ok(Self::wait_for_progress(
            self.flush_progress_tx.subscribe(),
            move |p| p.last_flushed_seq.is_some_and(|seq| seq >= target_seq),
        ))
    }

    async fn close(&mut self) -> Result<(), WalError> {
        if let Some(result) = self
            .task_executor
            .shutdown_or_deregister_task(WAL_BUFFER_TASK_NAME)
            .await
        {
            return Ok(result?);
        };
        self.inner
            .write()
            .mark_closed(WalError::Closed, &self.table_store);
        publish_closed(&self.flush_progress_tx, WalError::Closed);
        Ok(())
    }
}

impl SlateDbWalWriterInner {
    fn check_exited(&self) -> Result<(), WalError> {
        match self.flush_task_exited_reason.as_ref() {
            Some(err) => Err(err.clone()),
            None => Ok(()),
        }
    }

    fn send_flush_msg(&self, msg: WalFlushWork) -> Result<(), WalError> {
        self.check_exited()?;
        self.flush_tx.send(msg).map_err(WalError::from)
    }

    fn append(&mut self, entries: &[RowEntry]) -> Result<(), WalError> {
        // TODO: validate the seq number is always increasing.
        self.check_exited()?;
        for entry in entries {
            self.current_wal.append(entry.clone());
        }
        if let Some(seq) = self.current_wal.last_seq() {
            self.last_appended_seq = Some(seq);
        }
        Ok(())
    }

    /// Queues one `FreezeAndFlush` message when no message already waits in the channel.
    /// Returns `true` when this call queues a new message.
    fn queue_freeze_and_flush(&mut self) -> Result<bool, WalError> {
        if self.freeze_and_flush_queued {
            return Ok(false);
        }
        self.send_flush_msg(WalFlushWork::FreezeAndFlush)?;
        self.freeze_and_flush_queued = true;
        Ok(true)
    }

    /// Queues `FreezeAndFlush` when `current_wal` reaches `max_wal_bytes_size` and no message
    /// waits in the queue. Returns `(queued, estimated_bytes)`.
    fn maybe_trigger_flush(
        &mut self,
        table_store: &WalTableStore,
        max_wal_bytes_size: usize,
    ) -> Result<(bool, usize), WalError> {
        self.check_exited()?;
        let queued = if self.needs_flush(table_store, max_wal_bytes_size) {
            self.queue_freeze_and_flush()?
        } else {
            false
        };
        Ok((queued, self.estimated_bytes(table_store)))
    }

    fn needs_flush(&self, table_store: &WalTableStore, max_wal_bytes_size: usize) -> bool {
        // check the size of the current wal
        let current_wal_size =
            table_store.estimate_encoded_size(self.current_wal.len(), self.current_wal.size());
        trace!(
            "checking flush trigger [current_wal_size={}, max_wal_bytes_size={}]",
            format_bytes_si(current_wal_size as u64),
            format_bytes_si(max_wal_bytes_size as u64),
        );
        current_wal_size >= max_wal_bytes_size
    }

    /// Returns the list of immutable WALs that need to be flushed.
    /// Used by the handler to determine which WALs to write to storage.
    fn flushing_wals(&self) -> Vec<(u64, Arc<WalBuffer>)> {
        let flushing_wals: Vec<_> = self.immutable_wals.iter().cloned().collect();
        for (wal_id, _wal) in flushing_wals.iter() {
            assert!(*wal_id > self.last_flushed_wal_id);
        }
        flushing_wals
    }

    /// Returns the total size of all unflushed WALs in bytes.
    fn estimated_bytes(&self, table_store: &WalTableStore) -> usize {
        let current_wal_size =
            table_store.estimate_encoded_size(self.current_wal.len(), self.current_wal.size());
        let imm_wal_size = self
            .immutable_wals
            .iter()
            .map(|(_, wal)| table_store.estimate_encoded_size(wal.len(), wal.size()))
            .sum::<usize>();
        current_wal_size + imm_wal_size
    }

    fn status(&self, table_store: &WalTableStore) -> Result<WalStatus, WalStatus> {
        let status = self.compute_status(table_store);
        if status.closed_reason.is_none() {
            Ok(status)
        } else {
            Err(status)
        }
    }

    fn compute_status(&self, table_store: &WalTableStore) -> WalStatus {
        let flushing_wal_entries_count = self
            .immutable_wals
            .iter()
            .map(|(_, wal)| wal.len())
            .sum::<usize>();
        let buffered_wal_entries_count = self.current_wal.len() + flushing_wal_entries_count;
        WalStatus {
            closed_reason: self.flush_task_exited_reason.clone(),
            estimated_bytes: self.estimated_bytes(table_store),
            last_flushed_wal_id: self.last_flushed_wal_id,
            last_flushed_seq: self.last_flushed_seq,
            buffered_wal_entries_count,
        }
    }

    fn mark_closed(&mut self, reason: WalError, table_store: &WalTableStore) -> WalStatus {
        self.flush_task_exited_reason = Some(reason);
        self.freeze_current_wal();
        self.immutable_wals.clear();
        self.compute_status(table_store)
    }

    fn freeze_current_wal(&mut self) -> u64 {
        if self.current_wal.is_empty() {
            return self.next_wal_id - 1;
        }
        let next_wal_id = self.next_wal_id;
        self.next_wal_id += 1;
        let current_wal = std::mem::replace(&mut self.current_wal, WalBuffer::new());
        self.immutable_wals
            .push_back((next_wal_id, Arc::new(current_wal)));
        next_wal_id
    }

    fn record_flushed_wal(&mut self, flushed_wal_id: u64, flushed_wal: &Arc<WalBuffer>) {
        let (front_wal_id, front_wal_buffer) = self
            .immutable_wals
            .pop_front()
            .expect("no immutable wals found to pop");
        assert_eq!(front_wal_id, flushed_wal_id);
        assert!(Arc::ptr_eq(&front_wal_buffer, flushed_wal));
        assert_eq!(
            flushed_wal_id,
            self.last_flushed_wal_id + 1,
            "flushed wal id {} not next wal id after previous flushed {}",
            flushed_wal_id,
            self.last_flushed_wal_id
        );
        self.last_flushed_wal_id = flushed_wal_id;
        if let Some(seq) = flushed_wal.last_seq() {
            if let Some(last_flushed_seq) = self.last_flushed_seq {
                assert!(seq > last_flushed_seq);
            }
            self.last_flushed_seq = Some(seq);
        }
    }
}

impl WalBuffer {
    /// Creates a new empty `WalBuffer`.
    fn new() -> Self {
        Self {
            entries: VecDeque::new(),
            last_seq: None,
            entries_size: 0,
        }
    }

    fn append(&mut self, entry: RowEntry) {
        self.last_seq = Some(entry.seq);
        self.entries_size += entry.estimated_size();
        self.entries.push_back(entry);
    }

    /// Returns an iterator to iterate over the entries.
    fn iter(&self) -> WalBufferIterator {
        WalBufferIterator::new(self)
    }

    /// Returns true if the buffer is empty.
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns the number of entries in the buffer.
    fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns the size of entries in bytes.
    fn size(&self) -> usize {
        self.entries_size
    }

    /// Returns the last sequence number written to this buffer.
    fn last_seq(&self) -> Option<u64> {
        self.last_seq
    }
}

fn publish_flushed(
    flush_progress_tx: &watch::Sender<WalFlushProgress>,
    last_flushed_wal_id: u64,
    last_flushed_seq: Option<u64>,
) {
    flush_progress_tx.send_modify(|progress| {
        progress.last_flushed_wal_id = last_flushed_wal_id;
        progress.last_flushed_seq = last_flushed_seq;
    });
}

fn publish_closed(flush_progress_tx: &watch::Sender<WalFlushProgress>, reason: WalError) {
    flush_progress_tx.send_if_modified(|progress| {
        if progress.closed_reason.is_none() {
            progress.closed_reason = Some(reason);
            true
        } else {
            false
        }
    });
}

impl WalBufferIterator {
    /// Creates a new iterator from a WalBuffer.
    /// This clones all entries from the buffer.
    pub(crate) fn new(wal_buffer: &WalBuffer) -> Self {
        let entries = wal_buffer.entries.iter().cloned().collect::<Vec<_>>();
        Self {
            entries: entries.into_iter(),
        }
    }

    pub(crate) fn next(&mut self) -> Option<RowEntry> {
        self.entries.next()
    }
}

enum WalFlushWork {
    /// Freeze the current WAL when this queued message runs, then flush all frozen WALs.
    /// Clears `freeze_and_flush_queued` when consumed.
    FreezeAndFlush,
    /// Freeze the current WAL on an interval tick, then flush all frozen WALs.
    /// Leaves `freeze_and_flush_queued` intact so ticks never clear a queued channel message.
    ScheduledFreezeAndFlush,
    /// Flush the already-frozen WALs without freezing the current one. The caller
    /// must freeze the current WAL first if it wants it included in the flush.
    FlushFrozen,
    Subscribe {
        listener: wal::WalStatusListener,
    },
}

impl Debug for WalFlushWork {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            WalFlushWork::FreezeAndFlush => f.write_str("FreezeAndFlush"),
            WalFlushWork::ScheduledFreezeAndFlush => f.write_str("ScheduledFreezeAndFlush"),
            WalFlushWork::FlushFrozen => f.write_str("FlushFrozen"),
            WalFlushWork::Subscribe { .. } => f.write_str("Subscribe"),
        }
    }
}

struct WalFlushHandler {
    max_flush_interval: Option<Duration>,
    writer_epoch: u64,
    inner: Arc<parking_lot::RwLock<SlateDbWalWriterInner>>,
    table_store: Arc<WalTableStore>,
    stats: Arc<WalBufferStats>,
    flush_progress_tx: watch::Sender<WalFlushProgress>,
    /// Stores the first flush error from `do_flush` so `cleanup` reports it even when
    /// `Db::close` already wrote `Ok(())` to the shared close result.
    flush_error: Option<SlateDBError>,
    listener: Option<wal::WalStatusListener>,
}

impl WalFlushHandler {
    /// Writes all frozen WALs. Freezes `current_wal` first when `freeze` is true, and clears
    /// `freeze_and_flush_queued` when consuming a queued `FreezeAndFlush` message.
    #[instrument(level = "trace", skip_all, err(level = tracing::Level::DEBUG))]
    async fn do_flush(&self, freeze: bool, clear_queued: bool) -> Result<(), SlateDBError> {
        let flushing_wals = {
            let mut inner = self.inner.write();
            if clear_queued {
                inner.freeze_and_flush_queued = false;
            }
            if freeze {
                inner.freeze_current_wal();
            }
            inner.flushing_wals()
        };

        for (wal_id, wal) in flushing_wals {
            let result = self.do_flush_one_wal(wal_id, wal.clone()).await;
            if let Err(e) = &result {
                // Defer error publication to `cleanup` once the task enters its fatal state.
                error!("failed to flush WAL [wal_id={}]", wal_id);
                return Err(e.clone());
            }

            // increment the last flushed wal id, and last flushed seq
            let status = {
                let mut inner = self.inner.write();
                inner.record_flushed_wal(wal_id, &wal);
                inner.compute_status(&self.table_store)
            };

            if Arc::strong_count(&wal) > 1 {
                warn!("outstanding references to wal id {} after flushing", wal_id);
            }
            drop(wal);
            let flushed_wal_id = status.last_flushed_wal_id;
            let flushed_seq = status.last_flushed_seq;
            self.notify_listener(WalEvent::WalFlushed(status));
            publish_flushed(&self.flush_progress_tx, flushed_wal_id, flushed_seq);
        }

        Ok(())
    }

    async fn do_flush_one_wal(&self, wal_id: u64, wal: Arc<WalBuffer>) -> Result<(), SlateDBError> {
        self.stats.flushes.increment(1);

        let mut sst_builder = self
            .table_store
            .table_builder()
            .with_writer_epoch(self.writer_epoch);
        let mut iter = wal.iter();
        while let Some(entry) = iter.next() {
            sst_builder.add(entry).await?;
        }

        let encoded_sst = sst_builder.build().await?;
        let written_bytes = encoded_sst.remaining_len() as u64;
        self.table_store
            .write_sst(wal_id.into(), &encoded_sst)
            .await?;
        self.stats.flush_bytes.increment(written_bytes);
        Ok(())
    }

    fn notify_listener(&self, event: WalEvent) {
        if let Some(l) = self.listener.as_ref() {
            (*l)(event);
        }
    }
}

#[async_trait]
impl MessageHandler<WalFlushWork> for WalFlushHandler {
    fn tickers(&mut self) -> Vec<MessageTickerDef<WalFlushWork>> {
        if let Some(max_flush_interval) = self.max_flush_interval {
            return vec![MessageTickerDef::new(
                max_flush_interval,
                Box::new(|| WalFlushWork::ScheduledFreezeAndFlush),
            )];
        }
        vec![]
    }

    async fn handle(&mut self, message: WalFlushWork) -> Result<(), SlateDBError> {
        let result = match message {
            WalFlushWork::FreezeAndFlush => self.do_flush(true, true).await,
            WalFlushWork::ScheduledFreezeAndFlush => self.do_flush(true, false).await,
            WalFlushWork::FlushFrozen => self.do_flush(false, false).await,
            WalFlushWork::Subscribe { listener } => {
                // TODO: support multiple listeners. For now, the db listener is the only one
                assert!(self.listener.is_none());
                self.listener = Some(listener);
                Ok(())
            }
        };
        if let Err(err) = &result {
            self.flush_error = Some(err.clone());
        }
        result
    }

    async fn cleanup(
        &mut self,
        mut messages: BoxStream<'async_trait, WalFlushWork>,
        result: Result<(), SlateDBError>,
    ) -> Result<(), SlateDBError> {
        let error = self
            .flush_error
            .take()
            .or_else(|| result.err())
            .map(WalError::from)
            .unwrap_or(WalError::Closed);

        let final_status = self
            .inner
            .write()
            .mark_closed(error.clone(), &self.table_store);
        self.notify_listener(WalEvent::WalClosed(final_status.clone()));
        publish_closed(&self.flush_progress_tx, error);

        // drain remaining messages
        while let Some(msg) = messages.next().await {
            match msg {
                WalFlushWork::FreezeAndFlush
                | WalFlushWork::ScheduledFreezeAndFlush
                | WalFlushWork::FlushFrozen => {}
                WalFlushWork::Subscribe { listener } => {
                    (*listener)(WalEvent::WalClosed(final_status.clone()))
                }
            }
        }
        Ok(())
    }
}

/// Interface for getting information about the current state of the Wal
#[derive(Clone)]
struct SlateDbWalObserver {
    inner: Arc<parking_lot::RwLock<SlateDbWalWriterInner>>,
    table_store: Arc<WalTableStore>,
}

impl wal::WalObserver for SlateDbWalObserver {
    /// Gets information about the Wal buffer's current state
    fn status(&self) -> Result<WalStatus, WalStatus> {
        self.inner.read().status(self.table_store.as_ref())
    }

    fn subscribe(&self, listener: wal::WalStatusListener) -> Result<(), WalError> {
        self.inner
            .read()
            .send_flush_msg(WalFlushWork::Subscribe { listener })
    }
}

pub mod stats {
    use slatedb_common::metrics::{CounterFn, GaugeFn, MetricsRecorderHelper};
    use std::sync::Arc;

    macro_rules! wal_stat_name {
        ($suffix:expr) => {
            concat!("slatedb.wal.", $suffix)
        };
    }

    pub const WAL_BUFFER_FLUSHES: &str = wal_stat_name!("wal_buffer_flushes");
    pub const WAL_BUFFER_FLUSH_REQUESTS: &str = wal_stat_name!("wal_buffer_flush_requests");
    pub const WAL_BUFFER_ESTIMATED_BYTES: &str = wal_stat_name!("wal_buffer_estimated_bytes");
    pub const WAL_FLUSH_BYTES: &str = wal_stat_name!("wal_flush_bytes");

    pub(super) struct WalBufferStats {
        pub(super) estimated_bytes: Arc<dyn GaugeFn>,
        pub(super) flushes: Arc<dyn CounterFn>,
        pub(super) flush_requests: Arc<dyn CounterFn>,
        pub(super) flush_bytes: Arc<dyn CounterFn>,
    }

    impl WalBufferStats {
        pub(super) fn new(recorder: &MetricsRecorderHelper) -> Self {
            Self {
                estimated_bytes: recorder.gauge(WAL_BUFFER_ESTIMATED_BYTES).register(),
                flushes: recorder.counter(WAL_BUFFER_FLUSHES).register(),
                flush_requests: recorder.counter(WAL_BUFFER_FLUSH_REQUESTS).register(),
                flush_bytes: recorder.counter(WAL_FLUSH_BYTES).register(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db_status::{ClosedResultWriter, DbStatusManager};
    use crate::format::sst::SsTableFormat;
    use crate::object_store_tag::TableStoreKind;
    use crate::oracle::DbOracle;
    use crate::test_utils::GatedObjectStore;
    use crate::types::{RowEntry, ValueDeletable};
    use crate::wal::slatedb::sst_iterator::{WalSstIterator, WalSstIteratorOptions};
    use bytes::Bytes;
    use object_store::{memory::InMemory, path::Path, ObjectStore};
    use slatedb_common::clock::DefaultSystemClock;
    use slatedb_common::metrics::{
        lookup_metric, DefaultMetricsRecorder, MetricLevel, MetricsRecorderHelper,
    };
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    fn make_entry(key: &str, value: &str, seq: u64, create_ts: Option<i64>) -> RowEntry {
        RowEntry::new(
            Bytes::from(key.to_string()),
            ValueDeletable::Value(Bytes::from(value.to_string())),
            seq,
            create_ts,
            None,
        )
    }

    #[test]
    fn test_new_buffer_initial_state() {
        let buffer = WalBuffer::new();

        assert!(buffer.is_empty());
        assert_eq!(buffer.len(), 0);
        assert_eq!(buffer.size(), 0);
        assert_eq!(buffer.last_seq(), None);
    }

    #[test]
    fn test_append_single_entry() {
        let mut buffer = WalBuffer::new();
        let entry = make_entry("key1", "value1", 42, Some(1000));
        let expected_size = entry.estimated_size();

        buffer.append(entry);

        assert!(!buffer.is_empty());
        assert_eq!(buffer.len(), 1);
        assert_eq!(buffer.size(), expected_size);
        assert_eq!(buffer.last_seq(), Some(42));
    }

    #[test]
    fn test_append_multiple_entries() {
        let mut buffer = WalBuffer::new();

        let entry1 = make_entry("key1", "value1", 10, Some(100));
        let entry2 = make_entry("key2", "value2", 20, Some(200));
        let entry3 = make_entry("key3", "value3", 30, Some(300));
        let entry4 = make_entry("key4", "value4", 40, None);

        let size1 = entry1.estimated_size();
        let size2 = entry2.estimated_size();
        let size3 = entry3.estimated_size();
        let size4 = entry4.estimated_size();

        buffer.append(entry1);
        buffer.append(entry2);
        buffer.append(entry3);
        buffer.append(entry4);

        assert_eq!(buffer.len(), 4);
        assert_eq!(buffer.size(), size1 + size2 + size3 + size4);
        assert_eq!(buffer.last_seq(), Some(40));
    }

    #[test]
    fn test_iter() {
        let mut buffer = WalBuffer::new();
        let mut iter = buffer.iter();
        assert!(iter.next().is_none());

        let entry1 = make_entry("key1", "value1", 1, Some(100));
        let entry2 = make_entry("key2", "value2", 2, Some(200));
        let entry3 = make_entry("key3", "value3", 3, Some(300));

        buffer.append(entry1.clone());
        buffer.append(entry2.clone());
        buffer.append(entry3.clone());

        let mut iter = buffer.iter();
        let read1 = iter.next().unwrap();
        assert_eq!(read1.key, entry1.key);
        assert_eq!(read1.seq, entry1.seq);

        let read2 = iter.next().unwrap();
        assert_eq!(read2.key, entry2.key);
        assert_eq!(read2.seq, entry2.seq);

        let read3 = iter.next().unwrap();
        assert_eq!(read3.key, entry3.key);
        assert_eq!(read3.seq, entry3.seq);

        assert!(iter.next().is_none());

        let mut iter = buffer.iter();
        buffer.append(make_entry("key4", "value4", 4, None));

        let mut count = 0;
        while iter.next().is_some() {
            count += 1;
        }
        assert_eq!(count, 3);

        let mut iter = buffer.iter();
        let mut count = 0;
        while iter.next().is_some() {
            count += 1;
        }
        assert_eq!(count, 4);
    }

    #[test]
    fn test_large_entry_size() {
        let mut buffer = WalBuffer::new();

        let large_key = "k".repeat(10_000);
        let large_value = "v".repeat(100_000);
        let entry = RowEntry::new(
            Bytes::from(large_key),
            ValueDeletable::Value(Bytes::from(large_value)),
            1,
            None,
            None,
        );
        let expected_size = entry.estimated_size();

        buffer.append(entry);

        assert_eq!(buffer.size(), expected_size);
        assert!(buffer.size() > 100_000);
    }

    async fn setup_wal_buffer() -> (
        SlateDbWalWriter,
        Arc<WalTableStore>,
        Arc<DbStatusManager>,
        Arc<DefaultMetricsRecorder>,
    ) {
        setup_wal_buffer_with_flush_interval(Duration::from_millis(10)).await
    }

    async fn setup_wal_buffer_with_flush_interval(
        flush_interval: Duration,
    ) -> (
        SlateDbWalWriter,
        Arc<WalTableStore>,
        Arc<DbStatusManager>,
        Arc<DefaultMetricsRecorder>,
    ) {
        setup_wal_buffer_with_args(Some(flush_interval), Arc::new(|_status| {})).await
    }

    async fn setup_wal_buffer_with_args(
        flush_interval: Option<Duration>,
        listener: wal::WalStatusListener,
    ) -> (
        SlateDbWalWriter,
        Arc<WalTableStore>,
        Arc<DbStatusManager>,
        Arc<DefaultMetricsRecorder>,
    ) {
        setup_wal_buffer_with_store_and_args(Arc::new(InMemory::new()), 0, flush_interval, listener)
            .await
    }

    async fn setup_wal_buffer_with_store_and_args(
        object_store: Arc<dyn ObjectStore>,
        last_flushed_wal_id: u64,
        flush_interval: Option<Duration>,
        listener: wal::WalStatusListener,
    ) -> (
        SlateDbWalWriter,
        Arc<WalTableStore>,
        Arc<DbStatusManager>,
        Arc<DefaultMetricsRecorder>,
    ) {
        let table_store = Arc::new(WalTableStore::new(
            object_store,
            SsTableFormat::default(),
            Path::from("/root"),
            TableStoreKind::Main,
        ));
        let system_clock = Arc::new(DefaultSystemClock::new());
        let status_manager = Arc::new(DbStatusManager::new(0));
        let oracle = Arc::new(DbOracle::new(0, 0, 0, status_manager.clone()));
        let recorder = Arc::new(DefaultMetricsRecorder::new());
        let helper = MetricsRecorderHelper::new(recorder.clone(), MetricLevel::default());
        let task_executor = Arc::new(MessageHandlerExecutor::new(
            status_manager.clone(),
            system_clock.clone(),
        ));
        let wal_buffer = SlateDbWalWriter::start_new(
            status_manager.result_reader(),
            &helper,
            last_flushed_wal_id,
            1, // writer_epoch
            table_store.clone(),
            1000,           // max_wal_bytes_size
            4096,           // max_wal_flushes_before_l0_flush
            flush_interval, // max_flush_interval
            task_executor.clone(),
        )
        .await
        .unwrap();
        let observer = wal_buffer.observer();
        observer
            .subscribe(Arc::new(move |status| {
                (*listener)(status.clone());
                let WalEvent::WalFlushed(status) = status else {
                    return;
                };
                oracle.advance_durable_seq(status.last_flushed_seq.unwrap_or(0))
            }))
            .unwrap();
        task_executor
            .monitor_on(&Handle::current())
            .expect("failed to monitor executor");
        (wal_buffer, table_store, status_manager, recorder)
    }

    #[tokio::test]
    async fn test_should_flush_memtable_at_max_wal_gap() {
        let (wal_buffer, _, _, _) = setup_wal_buffer().await;
        let max_wal_gap = wal_buffer.max_wal_flushes_before_l0_flush;
        let last_flushed_wal_id = max_wal_gap + 10;
        wal_buffer.inner.write().last_flushed_wal_id = last_flushed_wal_id;

        assert!(!wal_buffer.should_flush_memtable(last_flushed_wal_id - max_wal_gap + 1));
        assert!(wal_buffer.should_flush_memtable(last_flushed_wal_id - max_wal_gap));
        assert!(wal_buffer.should_flush_memtable(last_flushed_wal_id - max_wal_gap - 1));
        assert!(!wal_buffer.should_flush_memtable(last_flushed_wal_id + 1));
    }

    #[tokio::test]
    async fn test_flush_returns_frozen_wal_id_before_upload() {
        let (mut writer, table_store, _, _) =
            setup_wal_buffer_with_flush_interval(Duration::from_secs(3600)).await;
        let empty = writer.flush().await.unwrap();
        assert_eq!(empty.wal_id, 0);
        empty.completion.await.unwrap();

        writer
            .append(&[make_entry("before", "v1", 1, None)])
            .await
            .unwrap();
        let first = writer.flush().await.unwrap();
        assert_eq!(first.wal_id, 1);
        assert_eq!(writer.status().unwrap().last_flushed_wal_id, 0);
        let repeated = writer.flush().await.unwrap();
        assert_eq!(repeated.wal_id, first.wal_id);

        writer
            .append(&[make_entry("after", "v2", 2, None)])
            .await
            .unwrap();
        let second = writer.flush().await.unwrap();
        assert_eq!(second.wal_id, 2);
        first.completion.await.unwrap();
        repeated.completion.await.unwrap();
        second.completion.await.unwrap();

        for (wal_id, key) in [(1, "before"), (2, "after")] {
            let table = table_store.open_sst(wal_id.into()).await.unwrap();
            let mut iter =
                WalSstIterator::new(table, table_store.clone(), WalSstIteratorOptions::default())
                    .await
                    .unwrap();
            assert_eq!(iter.next().await.unwrap().unwrap().key, Bytes::from(key));
            assert!(iter.next().await.unwrap().is_none());
        }
        let empty = writer.flush().await.unwrap();
        assert_eq!(empty.wal_id, 2);
        empty.completion.await.unwrap();
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_flush_writes_only_wals_frozen_by_its_call() {
        // No ticker: its first tick fires immediately and would freeze the current WAL.
        let (mut writer, table_store, _, _) =
            setup_wal_buffer_with_args(None, Arc::new(|_status| {})).await;
        writer
            .append(&[make_entry("before", "v1", 1, None)])
            .await
            .unwrap();
        let first = writer.flush().await.unwrap();
        assert_eq!(first.wal_id, 1);
        // Appended after flush() froze WAL 1 but before the flush task runs.
        writer
            .append(&[make_entry("after", "v2", 2, None)])
            .await
            .unwrap();
        first.completion.await.unwrap();

        // Only WAL 1 was written; seq 2 is still buffered and not durable.
        let status = writer.status().unwrap();
        assert_eq!(status.last_flushed_wal_id, 1);
        assert_eq!(status.last_flushed_seq, Some(1));
        assert_eq!(status.buffered_wal_entries_count, 1);

        let second = writer.flush().await.unwrap();
        assert_eq!(second.wal_id, 2);
        second.completion.await.unwrap();
        let status = writer.status().unwrap();
        assert_eq!(status.last_flushed_wal_id, 2);
        assert_eq!(status.last_flushed_seq, Some(2));
        assert_eq!(status.buffered_wal_entries_count, 0);

        for (wal_id, key) in [(1, "before"), (2, "after")] {
            let table = table_store.open_sst(wal_id.into()).await.unwrap();
            let mut iter =
                WalSstIterator::new(table, table_store.clone(), WalSstIteratorOptions::default())
                    .await
                    .unwrap();
            assert_eq!(iter.next().await.unwrap().unwrap().key, Bytes::from(key));
            assert!(iter.next().await.unwrap().is_none());
        }
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_request_flush_includes_writes_appended_before_flush_runs() {
        // No ticker: its first tick fires immediately and would freeze the current WAL.
        let (mut writer, table_store, _, recorder) =
            setup_wal_buffer_with_args(None, Arc::new(|_status| {})).await;
        writer
            .append(&[make_entry("before", "v1", 1, None)])
            .await
            .unwrap();
        let flush = writer.request_flush().await.unwrap();
        let status = writer.status().unwrap();
        assert_eq!(status.last_flushed_wal_id, 0);
        assert_eq!(status.buffered_wal_entries_count, 1);

        // Appended after request_flush() queued the work but before the flush task runs.
        writer
            .append(&[make_entry("after", "v2", 2, None)])
            .await
            .unwrap();
        flush.await.unwrap();

        // Both entries land in one WAL object and become durable together.
        let status = writer.status().unwrap();
        assert_eq!(status.last_flushed_wal_id, 1);
        assert_eq!(status.last_flushed_seq, Some(2));
        assert_eq!(status.buffered_wal_entries_count, 0);
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(1));

        let table = table_store.open_sst(1.into()).await.unwrap();
        let mut iter =
            WalSstIterator::new(table, table_store.clone(), WalSstIteratorOptions::default())
                .await
                .unwrap();
        let first = iter.next().await.unwrap().unwrap();
        assert_eq!(first.key, Bytes::from("before"));
        assert_eq!(first.seq, 1);
        let second = iter.next().await.unwrap().unwrap();
        assert_eq!(second.key, Bytes::from("after"));
        assert_eq!(second.seq, 2);
        assert!(iter.next().await.unwrap().is_none());

        // Requesting a flush with an empty buffer succeeds without writing another WAL.
        writer.request_flush().await.unwrap().await.unwrap();
        assert_eq!(writer.status().unwrap().last_flushed_wal_id, 1);
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(1));
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_request_flush_interleaved_with_eager_flush() {
        let (mut writer, table_store, _, _) =
            setup_wal_buffer_with_args(None, Arc::new(|_status| {})).await;

        // Eager flush followed by deferred request_flush: eager flush cuts WAL 1, and
        // request_flush coalesces both later writes into WAL 2.
        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let eager = writer.flush().await.unwrap();
        assert_eq!(eager.wal_id, 1);
        writer
            .append(&[make_entry("k2", "v2", 2, None)])
            .await
            .unwrap();
        let deferred = writer.request_flush().await.unwrap();
        writer
            .append(&[make_entry("k3", "v3", 3, None)])
            .await
            .unwrap();
        eager.completion.await.unwrap();
        deferred.await.unwrap();

        let status = writer.status().unwrap();
        assert_eq!(status.last_flushed_wal_id, 2);
        assert_eq!(status.last_flushed_seq, Some(3));

        // Deferred request_flush followed by eager flush: eager flush freezes WAL 3 with
        // rows appended before it; rows after it go to WAL 4.
        writer
            .append(&[make_entry("k4", "v4", 4, None)])
            .await
            .unwrap();
        let deferred = writer.request_flush().await.unwrap();
        writer
            .append(&[make_entry("k5", "v5", 5, None)])
            .await
            .unwrap();
        let eager = writer.flush().await.unwrap();
        assert_eq!(eager.wal_id, 3);
        writer
            .append(&[make_entry("k6", "v6", 6, None)])
            .await
            .unwrap();
        deferred.await.unwrap();
        eager.completion.await.unwrap();

        // Both deferred (seq 4) and eager (WAL 3) can complete as soon as WAL 3 is durable.
        // Flush explicitly to ensure WAL 4 (seq 6) is durable before reading it below.
        writer.request_flush().await.unwrap().await.unwrap();

        let status = writer.status().unwrap();
        assert_eq!(status.last_flushed_wal_id, 4);
        assert_eq!(status.last_flushed_seq, Some(6));

        for (wal_id, expected_keys) in [
            (1, vec!["k1"]),
            (2, vec!["k2", "k3"]),
            (3, vec!["k4", "k5"]),
            (4, vec!["k6"]),
        ] {
            let table = table_store.open_sst(wal_id.into()).await.unwrap();
            let mut iter =
                WalSstIterator::new(table, table_store.clone(), WalSstIteratorOptions::default())
                    .await
                    .unwrap();
            let mut actual_keys = Vec::new();
            while let Some(entry) = iter.next().await.unwrap() {
                actual_keys.push(String::from_utf8(entry.key.to_vec()).unwrap());
            }
            assert_eq!(actual_keys, expected_keys);
        }
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_request_flush_returns_error_when_closed() {
        let (mut writer, _, _, recorder) =
            setup_wal_buffer_with_args(None, Arc::new(|_status| {})).await;
        writer.close().await.unwrap();

        assert!(matches!(
            writer.request_flush().await,
            Err(WalError::Closed)
        ));
        assert_eq!(
            lookup_metric(&recorder, stats::WAL_BUFFER_FLUSH_REQUESTS),
            Some(1)
        );
    }

    async fn wait_for_put_arrivals(gated: &GatedObjectStore, n: usize) {
        tokio::time::timeout(
            Duration::from_secs(5),
            gated.put_opts_gate.wait_for_arrivals(n),
        )
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {n} WAL PUT arrivals"));
    }

    #[tokio::test]
    async fn test_request_flush_coalesces_concurrent_flushes() {
        let gated = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        gated.put_opts_gate.close();
        let (mut writer, table_store, _, recorder) =
            setup_wal_buffer_with_store_and_args(gated.clone(), 0, None, Arc::new(|_status| {}))
                .await;

        // First flush freezes WAL 1 and blocks at the object store gate.
        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let first_flush = writer.request_flush().await.unwrap();
        wait_for_put_arrivals(&gated, 1).await;

        // Appends and flush requests that arrive while WAL 1 uploads coalesce into WAL 2.
        let mut coalesced = Vec::new();
        for seq in 2..=16 {
            writer
                .append(&[make_entry(
                    &format!("k{seq}"),
                    &format!("v{seq}"),
                    seq,
                    None,
                )])
                .await
                .unwrap();
            coalesced.push(writer.request_flush().await.unwrap());
        }

        // Admit only WAL 1. Caller 1 completes, while coalesced callers wait for WAL 2.
        gated.put_opts_gate.admit(1);
        tokio::time::timeout(Duration::from_secs(5), first_flush)
            .await
            .expect("first flush timed out")
            .unwrap();
        wait_for_put_arrivals(&gated, 2).await;
        for fut in coalesced.iter_mut() {
            assert!(fut.as_mut().now_or_never().is_none());
        }

        // Append one more row without flushing while WAL 2 blocks at the gate.
        // Without coalescing, leftover `FreezeAndFlush` messages would cut WAL 3 and block.
        writer
            .append(&[make_entry("k17", "v17", 17, None)])
            .await
            .unwrap();

        // Admit only WAL 2. All 15 coalesced callers resolve without starting a third PUT.
        gated.put_opts_gate.admit(1);
        for fut in coalesced {
            tokio::time::timeout(Duration::from_secs(5), fut)
                .await
                .expect("coalesced flush timed out")
                .unwrap();
        }
        tokio::task::yield_now().await;

        assert_eq!(gated.put_opts_gate.arrivals(), 2);
        let status = writer.status().unwrap();
        assert_eq!(status.last_flushed_wal_id, 2);
        assert_eq!(status.last_flushed_seq, Some(16));
        assert_eq!(status.buffered_wal_entries_count, 1);
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(2));
        assert_eq!(
            lookup_metric(&recorder, stats::WAL_BUFFER_FLUSH_REQUESTS),
            Some(16)
        );

        let table = table_store.open_sst(2.into()).await.unwrap();
        let mut iter =
            WalSstIterator::new(table, table_store.clone(), WalSstIteratorOptions::default())
                .await
                .unwrap();
        let mut keys = Vec::new();
        while let Some(entry) = iter.next().await.unwrap() {
            keys.push(String::from_utf8(entry.key.to_vec()).unwrap());
        }
        let expected: Vec<String> = (2..=16).map(|i| format!("k{i}")).collect();
        assert_eq!(keys, expected);
        gated.put_opts_gate.release();
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_request_flush_waits_for_in_flight_wal_when_current_wal_is_empty() {
        let gated = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        gated.put_opts_gate.close();
        let (mut writer, _, _, recorder) =
            setup_wal_buffer_with_store_and_args(gated.clone(), 0, None, Arc::new(|_status| {}))
                .await;

        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let first_flush = writer.request_flush().await.unwrap();
        wait_for_put_arrivals(&gated, 1).await;

        // `current_wal` is empty, while WAL 1 still uploads from `immutable_wals`.
        let mut second_flush = writer.request_flush().await.unwrap();
        assert!(second_flush.as_mut().now_or_never().is_none());

        gated.put_opts_gate.release();
        first_flush.await.unwrap();
        second_flush.await.unwrap();

        assert_eq!(writer.status().unwrap().last_flushed_wal_id, 1);
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(1));
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_request_flush_empty_does_not_block_subsequent_flush() {
        let (mut writer, _, _, recorder) =
            setup_wal_buffer_with_args(None, Arc::new(|_status| {})).await;

        // Empty flush before any writes completes immediately without writing a WAL.
        writer.request_flush().await.unwrap().await.unwrap();
        assert_eq!(writer.status().unwrap().last_flushed_wal_id, 0);
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(0));

        // A later write and flush must still execute rather than hanging.
        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            writer.request_flush().await.unwrap(),
        )
        .await
        .expect("flush after empty request_flush timed out")
        .unwrap();

        let status = writer.status().unwrap();
        assert_eq!(status.last_flushed_wal_id, 1);
        assert_eq!(status.last_flushed_seq, Some(1));
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(1));

        // Another empty flush after durability succeeds without writing a second WAL.
        writer.request_flush().await.unwrap().await.unwrap();
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(1));
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_request_flush_propagates_error_to_all_coalesced_waiters() {
        let gated = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        gated.put_opts_gate.close();
        let (mut writer, _, _, _) =
            setup_wal_buffer_with_store_and_args(gated.clone(), 0, None, Arc::new(|_status| {}))
                .await;

        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let flush1 = writer.request_flush().await.unwrap();
        wait_for_put_arrivals(&gated, 1).await;

        writer
            .append(&[make_entry("k2", "v2", 2, None)])
            .await
            .unwrap();
        let flush2 = writer.request_flush().await.unwrap();
        writer
            .append(&[make_entry("k3", "v3", 3, None)])
            .await
            .unwrap();
        let flush3 = writer.request_flush().await.unwrap();
        let eager = writer.flush().await.unwrap();

        // Fail WAL 1 with AlreadyExists, which WalTableStore maps to WalError::Fenced.
        gated
            .put_opts_gate
            .set_error(|| object_store::Error::AlreadyExists {
                path: "wal".to_string(),
                source: Box::new(std::io::Error::other("fenced")),
            });
        gated.put_opts_gate.release();

        assert!(matches!(flush1.await, Err(WalError::Fenced)));
        assert!(matches!(flush2.await, Err(WalError::Fenced)));
        assert!(matches!(flush3.await, Err(WalError::Fenced)));
        assert!(matches!(eager.completion.await, Err(WalError::Fenced)));
    }

    #[tokio::test]
    async fn test_request_flush_completes_after_listener_notified() {
        let observed_seq = Arc::new(AtomicU64::new(0));
        let progress_before_listener = Arc::new(Mutex::new(None::<Option<u64>>));
        let progress_rx_slot: Arc<Mutex<Option<watch::Receiver<WalFlushProgress>>>> =
            Arc::new(Mutex::new(None));

        let observed_seq_clone = observed_seq.clone();
        let progress_before_clone = progress_before_listener.clone();
        let progress_rx_slot_clone = progress_rx_slot.clone();
        let listener: wal::WalStatusListener = Arc::new(move |event| {
            if let WalEvent::WalFlushed(status) = event {
                // Capture published progress inside the listener to prove `notify_listener`
                // runs strictly before `publish_flushed` wakes waiters.
                let published = progress_rx_slot_clone
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .borrow()
                    .last_flushed_seq;
                *progress_before_clone.lock().unwrap() = Some(published);
                observed_seq_clone.store(status.last_flushed_seq.unwrap_or(0), Ordering::Release);
            }
        });
        let (mut writer, _, _, _) = setup_wal_buffer_with_args(None, listener).await;
        *progress_rx_slot.lock().unwrap() = Some(writer.flush_progress_tx.subscribe());

        writer
            .append(&[make_entry("k1", "v1", 7, None)])
            .await
            .unwrap();
        writer.request_flush().await.unwrap().await.unwrap();

        assert_eq!(*progress_before_listener.lock().unwrap(), Some(None));
        assert_eq!(observed_seq.load(Ordering::Acquire), 7);
        assert_eq!(writer.flush_progress_tx.borrow().last_flushed_seq, Some(7));
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_request_flush_durable_before_close_returns_ok() {
        let (mut writer, _, status_manager, _) =
            setup_wal_buffer_with_args(None, Arc::new(|_status| {})).await;

        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let flush = writer.request_flush().await.unwrap();

        // Wait until `status_manager` records durability, then close before polling the future.
        status_manager
            .subscribe()
            .wait_for(|status| status.durable_seq >= 1)
            .await
            .unwrap();
        writer.close().await.unwrap();

        assert!(flush.await.is_ok());
    }

    #[tokio::test]
    async fn test_flush_empty_wal_after_restart_returns_immediately() {
        let (mut writer, _, _, recorder) = setup_wal_buffer_with_store_and_args(
            Arc::new(InMemory::new()),
            42,
            None,
            Arc::new(|_status| {}),
        )
        .await;

        let empty = writer.flush().await.unwrap();
        assert_eq!(empty.wal_id, 42);
        tokio::time::timeout(Duration::from_secs(5), empty.completion)
            .await
            .expect("empty flush after restart timed out")
            .unwrap();
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(0));
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_flush_skips_flush_frozen_when_freeze_and_flush_queued() {
        let gated = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        gated.put_opts_gate.close();
        let (mut writer, _, _, recorder) =
            setup_wal_buffer_with_store_and_args(gated.clone(), 0, None, Arc::new(|_status| {}))
                .await;

        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let flush1 = writer.request_flush().await.unwrap();
        wait_for_put_arrivals(&gated, 1).await;

        // Queue `FreezeAndFlush`, then eagerly freeze WAL 2 with no writes after it.
        writer
            .append(&[make_entry("k2", "v2", 2, None)])
            .await
            .unwrap();
        let req2 = writer.request_flush().await.unwrap();
        writer
            .append(&[make_entry("k3", "v3", 3, None)])
            .await
            .unwrap();
        let eager2 = writer.flush().await.unwrap();
        assert_eq!(eager2.wal_id, 2);

        // Release both WALs. `FreezeAndFlush` must flush WAL 2 and clear its queued flag.
        gated.put_opts_gate.release();
        flush1.await.unwrap();
        req2.await.unwrap();
        eager2.completion.await.unwrap();
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(2));
        assert!(!writer.inner.read().freeze_and_flush_queued);

        // A later write and deferred flush must still run without hanging.
        writer
            .append(&[make_entry("k4", "v4", 4, None)])
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            writer.request_flush().await.unwrap(),
        )
        .await
        .expect("subsequent request_flush timed out")
        .unwrap();
        assert_eq!(writer.status().unwrap().last_flushed_wal_id, 3);
        assert_eq!(writer.status().unwrap().last_flushed_seq, Some(4));
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_flush_waits_for_in_flight_wal_when_current_wal_is_empty() {
        let gated = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        gated.put_opts_gate.close();
        let (mut writer, _, _, recorder) =
            setup_wal_buffer_with_store_and_args(gated.clone(), 0, None, Arc::new(|_status| {}))
                .await;

        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let req1 = writer.request_flush().await.unwrap();
        wait_for_put_arrivals(&gated, 1).await;

        // `current_wal` is empty while WAL 1 uploads. Eager `flush()` must wait for WAL 1.
        let mut eager1 = writer.flush().await.unwrap();
        assert_eq!(eager1.wal_id, 1);
        assert!(eager1.completion.as_mut().now_or_never().is_none());

        // Queue WAL 2 behind WAL 1; admitting WAL 1 alone must satisfy `eager1`.
        writer
            .append(&[make_entry("k2", "v2", 2, None)])
            .await
            .unwrap();
        let req2 = writer.request_flush().await.unwrap();

        gated.put_opts_gate.admit(1);
        req1.await.unwrap();
        eager1.completion.await.unwrap();
        wait_for_put_arrivals(&gated, 2).await;

        gated.put_opts_gate.release();
        req2.await.unwrap();
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(2));
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_request_flush_wakes_on_clean_close_and_deregistered_close() {
        // Case 1: clean `close()` while a second WAL flush is queued behind WAL 1.
        let gated = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        gated.put_opts_gate.close();
        let (mut writer, _, _, _) =
            setup_wal_buffer_with_store_and_args(gated.clone(), 0, None, Arc::new(|_status| {}))
                .await;

        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let flush1 = writer.request_flush().await.unwrap();
        wait_for_put_arrivals(&gated, 1).await;

        writer
            .append(&[make_entry("k2", "v2", 2, None)])
            .await
            .unwrap();
        let flush2 = writer.request_flush().await.unwrap();

        // Admit WAL 1, then close before WAL 2 runs so `cleanup` closes WAL 2's waiter.
        gated.put_opts_gate.admit(1);
        writer.close().await.unwrap();
        flush1.await.unwrap();
        assert!(matches!(flush2.await, Err(WalError::Closed)));
        assert!(matches!(
            writer.append(&[make_entry("k3", "v3", 3, None)]).await,
            Err(WalError::Closed)
        ));
        assert!(matches!(writer.flush().await, Err(WalError::Closed)));

        // Case 2: `close()` fallback when `monitor_on` never started the handler task.
        let table_store = Arc::new(WalTableStore::new(
            Arc::new(InMemory::new()),
            SsTableFormat::default(),
            Path::from("/root"),
            TableStoreKind::Main,
        ));
        let status_manager = Arc::new(DbStatusManager::new(0));
        let recorder = Arc::new(DefaultMetricsRecorder::new());
        let helper = MetricsRecorderHelper::new(recorder, MetricLevel::default());
        let task_executor = Arc::new(MessageHandlerExecutor::new(
            status_manager.clone(),
            Arc::new(DefaultSystemClock::new()),
        ));
        let mut unmonitored = SlateDbWalWriter::start_new(
            status_manager.result_reader(),
            &helper,
            0,
            1,
            table_store,
            1000,
            4096,
            None,
            task_executor,
        )
        .await
        .unwrap();

        unmonitored
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let pending = unmonitored.request_flush().await.unwrap();
        unmonitored.close().await.unwrap();
        assert!(matches!(pending.await, Err(WalError::Closed)));
    }

    #[tokio::test]
    async fn test_request_flush_propagates_unavailable_error_and_fails_subsequent_ops() {
        let gated = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        gated.put_opts_gate.close();
        let (mut writer, _, _, _) =
            setup_wal_buffer_with_store_and_args(gated.clone(), 0, None, Arc::new(|_status| {}))
                .await;

        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let flush1 = writer.request_flush().await.unwrap();
        wait_for_put_arrivals(&gated, 1).await;

        writer
            .append(&[make_entry("k2", "v2", 2, None)])
            .await
            .unwrap();
        let flush2 = writer.request_flush().await.unwrap();

        gated
            .put_opts_gate
            .set_error(|| object_store::Error::Generic {
                store: "memory",
                source: Box::new(std::io::Error::other("io failure")),
            });
        gated.put_opts_gate.release();

        assert!(matches!(flush1.await, Err(WalError::Unavailable(_))));
        assert!(matches!(flush2.await, Err(WalError::Unavailable(_))));
        assert!(matches!(
            writer.request_flush().await,
            Err(WalError::Unavailable(_))
        ));
        assert!(matches!(
            writer.flush().await,
            Err(WalError::Unavailable(_))
        ));
        assert!(matches!(
            writer.append(&[make_entry("k3", "v3", 3, None)]).await,
            Err(WalError::Unavailable(_))
        ));
        assert!(matches!(
            writer.close().await,
            Err(WalError::Unavailable(_))
        ));
    }

    #[tokio::test]
    async fn test_size_triggered_flush_coalesces_with_request_flush() {
        // Direction A: oversized append sets `freeze_and_flush_queued`, then `request_flush`
        // coalesces into the same WAL 2.
        let gated = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        gated.put_opts_gate.close();
        let (mut writer, _, _, recorder) =
            setup_wal_buffer_with_store_and_args(gated.clone(), 0, None, Arc::new(|_status| {}))
                .await;

        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let flush1 = writer.request_flush().await.unwrap();
        wait_for_put_arrivals(&gated, 1).await;

        let large_val = "v".repeat(writer.max_wal_bytes_size);
        writer
            .append(&[make_entry("big", &large_val, 2, None)])
            .await
            .unwrap();
        let req2 = writer.request_flush().await.unwrap();
        writer
            .append(&[make_entry("k3", "v3", 3, None)])
            .await
            .unwrap();
        let req3 = writer.request_flush().await.unwrap();

        gated.put_opts_gate.release();
        flush1.await.unwrap();
        req2.await.unwrap();
        req3.await.unwrap();
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(2));
        writer.close().await.unwrap();

        // Direction B: `request_flush` sets `freeze_and_flush_queued`, then an oversized append
        // skips queuing a duplicate size-triggered flush.
        let gated = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        gated.put_opts_gate.close();
        let (mut writer, _, _, recorder) =
            setup_wal_buffer_with_store_and_args(gated.clone(), 0, None, Arc::new(|_status| {}))
                .await;

        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let flush1 = writer.request_flush().await.unwrap();
        wait_for_put_arrivals(&gated, 1).await;

        writer
            .append(&[make_entry("k2", "v2", 2, None)])
            .await
            .unwrap();
        let req2 = writer.request_flush().await.unwrap();
        let requests_before_big =
            lookup_metric(&recorder, stats::WAL_BUFFER_FLUSH_REQUESTS).unwrap();

        let large_val = "v".repeat(writer.max_wal_bytes_size);
        writer
            .append(&[make_entry("big", &large_val, 3, None)])
            .await
            .unwrap();
        assert_eq!(
            lookup_metric(&recorder, stats::WAL_BUFFER_FLUSH_REQUESTS),
            Some(requests_before_big)
        );
        let req3 = writer.request_flush().await.unwrap();

        gated.put_opts_gate.release();
        flush1.await.unwrap();
        req2.await.unwrap();
        req3.await.unwrap();
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(2));
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_dropped_request_flush_future_does_not_affect_coalesced_waiters() {
        let gated = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        gated.put_opts_gate.close();
        let (mut writer, _, _, recorder) =
            setup_wal_buffer_with_store_and_args(gated.clone(), 0, None, Arc::new(|_status| {}))
                .await;

        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let flush1 = writer.request_flush().await.unwrap();
        wait_for_put_arrivals(&gated, 1).await;

        writer
            .append(&[make_entry("k2", "v2", 2, None)])
            .await
            .unwrap();
        let flush2 = writer.request_flush().await.unwrap();
        writer
            .append(&[make_entry("k3", "v3", 3, None)])
            .await
            .unwrap();
        let flush3 = writer.request_flush().await.unwrap();
        writer
            .append(&[make_entry("k4", "v4", 4, None)])
            .await
            .unwrap();
        let flush4 = writer.request_flush().await.unwrap();

        // Drop the caller that queued WAL 2 and another coalesced waiter before WAL 2 runs.
        drop(flush2);
        drop(flush3);

        gated.put_opts_gate.release();
        flush1.await.unwrap();
        flush4.await.unwrap();

        assert_eq!(writer.status().unwrap().last_flushed_wal_id, 2);
        assert_eq!(writer.status().unwrap().last_flushed_seq, Some(4));
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(2));
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_partial_multi_wal_failure_resolves_flushed_and_fails_unflushed() {
        let gated = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        gated.put_opts_gate.close();
        let (mut writer, _, _, _) =
            setup_wal_buffer_with_store_and_args(gated.clone(), 0, None, Arc::new(|_status| {}))
                .await;

        // Block WAL 1 so WAL 2 and WAL 3 freeze into `immutable_wals` before the next pass.
        writer
            .append(&[make_entry("k1", "v1", 1, None)])
            .await
            .unwrap();
        let flush1 = writer.flush().await.unwrap();
        wait_for_put_arrivals(&gated, 1).await;

        writer
            .append(&[make_entry("k2", "v2", 2, None)])
            .await
            .unwrap();
        let eager2 = writer.flush().await.unwrap();
        let req2 = writer.request_flush().await.unwrap();

        writer
            .append(&[make_entry("k3", "v3", 3, None)])
            .await
            .unwrap();
        let eager3 = writer.flush().await.unwrap();
        let req3 = writer.request_flush().await.unwrap();
        assert_eq!(writer.inner.read().immutable_wals.len(), 3);

        // Admit WAL 1, then admit WAL 2 inside the single `[WAL 2, WAL 3]` pass, then fail WAL 3.
        gated.put_opts_gate.admit(1);
        wait_for_put_arrivals(&gated, 2).await;
        gated.put_opts_gate.admit(1);
        wait_for_put_arrivals(&gated, 3).await;

        gated
            .put_opts_gate
            .set_error(|| object_store::Error::Generic {
                store: "memory",
                source: Box::new(std::io::Error::other("wal 3 io error")),
            });
        gated.put_opts_gate.release();

        assert!(matches!(
            eager3.completion.await,
            Err(WalError::Unavailable(_))
        ));
        assert!(matches!(req3.await, Err(WalError::Unavailable(_))));
        assert!(flush1.completion.await.is_ok());
        assert!(eager2.completion.await.is_ok());
        assert!(req2.await.is_ok());
    }

    #[tokio::test]
    async fn test_scheduled_tick_does_not_clear_queued_flush_flag() {
        let gated = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
        let table_store = Arc::new(WalTableStore::new(
            gated.clone(),
            SsTableFormat::default(),
            Path::from("/root"),
            TableStoreKind::Main,
        ));
        let status_manager = Arc::new(DbStatusManager::new(0));
        let recorder = Arc::new(DefaultMetricsRecorder::new());
        let helper = MetricsRecorderHelper::new(recorder, MetricLevel::default());
        let (flush_tx, _flush_rx) = SafeSender::unbounded_channel(status_manager.result_reader());
        let (flush_progress_tx, _) = watch::channel(WalFlushProgress {
            last_flushed_wal_id: 0,
            last_flushed_seq: None,
            closed_reason: None,
        });
        let inner = Arc::new(parking_lot::RwLock::new(SlateDbWalWriterInner {
            current_wal: WalBuffer::new(),
            immutable_wals: VecDeque::new(),
            freeze_and_flush_queued: true,
            last_appended_seq: Some(1),
            last_flushed_wal_id: 0,
            next_wal_id: 1,
            last_flushed_seq: None,
            flush_task_exited_reason: None,
            flush_tx,
        }));
        inner
            .write()
            .append(&[make_entry("k1", "v1", 1, None)])
            .unwrap();
        let mut handler = WalFlushHandler {
            max_flush_interval: None,
            writer_epoch: 1,
            inner: inner.clone(),
            table_store,
            stats: Arc::new(WalBufferStats::new(&helper)),
            flush_progress_tx,
            flush_error: None,
            listener: None,
        };

        // Interval tick flushes WAL 1 without clearing the queued channel flag.
        handler
            .handle(WalFlushWork::ScheduledFreezeAndFlush)
            .await
            .unwrap();
        assert_eq!(inner.read().last_flushed_wal_id, 1);
        assert!(inner.read().freeze_and_flush_queued);

        // Consuming the queued `FreezeAndFlush` clears the flag.
        handler.handle(WalFlushWork::FreezeAndFlush).await.unwrap();
        assert!(!inner.read().freeze_and_flush_queued);
    }

    #[tokio::test]
    async fn test_append_empty_slice_and_seq_zero() {
        let (mut writer, _, _, recorder) =
            setup_wal_buffer_with_args(None, Arc::new(|_status| {})).await;

        // Empty slice leaves the buffer empty so `request_flush` is a no-op.
        writer.append(&[]).await.unwrap();
        writer.request_flush().await.unwrap().await.unwrap();
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(0));

        // Direct `WalWriter` callers can append `seq == 0`; `request_flush` must flush it.
        writer
            .append(&[make_entry("k0", "v0", 0, None)])
            .await
            .unwrap();
        writer.append(&[]).await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            writer.request_flush().await.unwrap(),
        )
        .await
        .expect("flush of seq 0 entry timed out")
        .unwrap();

        let status = writer.status().unwrap();
        assert_eq!(status.last_flushed_wal_id, 1);
        assert_eq!(status.last_flushed_seq, Some(0));
        assert_eq!(lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES), Some(1));
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_wait_for_progress_returns_closed_when_sender_dropped() {
        let (tx, rx) = watch::channel(WalFlushProgress {
            last_flushed_wal_id: 0,
            last_flushed_seq: None,
            closed_reason: None,
        });
        let fut = SlateDbWalWriter::wait_for_progress(rx, |p| p.last_flushed_wal_id >= 1);
        drop(tx);
        assert!(matches!(fut.await, Err(WalError::Closed)));
    }

    #[tokio::test]
    async fn test_basic_append_and_flush_operations() {
        let (mut wal_buffer, table_store, _, _) = setup_wal_buffer().await;

        // Append some entries
        let entry1 = make_entry("key1", "value1", 1, None);
        let entry2 = make_entry("key2", "value2", 2, None);

        wal_buffer
            .append(std::slice::from_ref(&entry1))
            .await
            .unwrap();
        wal_buffer
            .append(std::slice::from_ref(&entry2))
            .await
            .unwrap();

        // Flush the buffer
        wal_buffer.flush().await.unwrap().completion.await.unwrap();

        // Verify entries were written to storage
        let table = table_store.open_sst(1.into()).await.unwrap();
        let mut iter =
            WalSstIterator::new(table, table_store.clone(), WalSstIteratorOptions::default())
                .await
                .unwrap();

        let read_entry1 = iter.next().await.unwrap().unwrap();
        assert_eq!(read_entry1.key, entry1.key);
        assert_eq!(read_entry1.value, entry1.value);
        assert_eq!(read_entry1.seq, entry1.seq);

        let read_entry2 = iter.next().await.unwrap().unwrap();
        assert_eq!(read_entry2.key, entry2.key);
        assert_eq!(read_entry2.value, entry2.value);
        assert_eq!(read_entry2.seq, entry2.seq);

        assert!(iter.next().await.unwrap().is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_size_based_flush_triggering() {
        // Append an oversized entry to trigger a flush, then wait until its sequence is durable.
        let (mut wal_buffer, _, status_manager, _) =
            setup_wal_buffer_with_flush_interval(Duration::MAX).await;
        let seq = 1;
        let value = "v".repeat(wal_buffer.max_wal_bytes_size);
        wal_buffer
            .append(&[make_entry("key", &value, seq, None)])
            .await
            .unwrap();
        status_manager
            .subscribe()
            .wait_for(|status| status.durable_seq >= seq)
            .await
            .unwrap();

        assert_eq!(wal_buffer.status().unwrap().last_flushed_wal_id, 1);
    }

    #[tokio::test]
    async fn test_immutable_wal_reclaim() {
        let (mut wal_buffer, _, _, _) = setup_wal_buffer().await;

        // Append entries to create multiple WALs
        for i in 0..100 {
            let seq = i + 1;
            let entry = make_entry(&format!("key{}", i), &format!("value{}", i), seq, None);
            wal_buffer.append(&[entry]).await.unwrap();
            wal_buffer.flush().await.unwrap().completion.await.unwrap();
        }
        assert_eq!(wal_buffer.status().unwrap().last_flushed_wal_id, 100);
        assert_eq!(wal_buffer.inner.read().immutable_wals.len(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_maybe_trigger_flush_spams_flush_requests() {
        let (mut wal_buffer, _, _, recorder) =
            setup_wal_buffer_with_flush_interval(Duration::MAX).await;

        // Simulate many writers appending small entries through `append()`. Under load the WAL
        // stays over the size threshold across many calls, and each one would queue a redundant
        // flush request without deduplication.
        let num_writes: u64 = 100;
        for seq in 1..=num_writes {
            let entry = make_entry(&format!("key{}", seq), &format!("value{}", seq), seq, None);
            wal_buffer.append(&[entry]).await.unwrap();
        }

        let size_triggered_requests =
            lookup_metric(&recorder, stats::WAL_BUFFER_FLUSH_REQUESTS).unwrap();

        // Explicitly flush to drain everything, including any partial current WAL.
        wal_buffer.flush().await.unwrap().completion.await.unwrap();

        let actual_flushes = lookup_metric(&recorder, stats::WAL_BUFFER_FLUSHES).unwrap();

        // With the flush_requested flag, the number of size-triggered requests
        // should be bounded by the number of WALs, not by the number of writes.
        // Before the fix this was ~41 requests for 2 flushes (with 100 writes).
        assert!(
            actual_flushes >= 1,
            "expected at least one flush but got {}",
            actual_flushes,
        );
        assert!(
            size_triggered_requests <= actual_flushes,
            "size_triggered_requests ({}) should not exceed actual_flushes ({})",
            size_triggered_requests,
            actual_flushes,
        );
    }

    fn recording_listener() -> (wal::WalStatusListener, Arc<Mutex<Vec<WalEvent>>>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let recorder = events.clone();
        let listener = Arc::new(move |event| {
            recorder.lock().unwrap().push(event);
        });
        (listener, events)
    }

    #[tokio::test]
    async fn test_listener_notified_when_flush_task_flushes_wal() {
        // given:
        let (listener, events) = recording_listener();
        let (mut wal_buffer, _, _, _) =
            setup_wal_buffer_with_args(Some(Duration::MAX), listener).await;

        // when: Append an entry and explicitly flush it, driving the background flush task.
        wal_buffer
            .append(&[make_entry("key1", "value1", 1, None)])
            .await
            .unwrap();
        wal_buffer.flush().await.unwrap().completion.await.unwrap();

        // then: the listener should have been notified that wal 1 was flushed.
        let recorded = events.lock().unwrap().clone();
        let mut flushed: Vec<_> = recorded
            .iter()
            .filter_map(|e| {
                let WalEvent::WalFlushed(status) = e else {
                    return None;
                };
                Some(status)
            })
            .collect();
        assert_eq!(flushed.len(), 1);
        let status = flushed.pop().unwrap();
        assert_eq!(status.last_flushed_wal_id, 1);
        assert_eq!(status.last_flushed_seq, Some(1));
    }
}
