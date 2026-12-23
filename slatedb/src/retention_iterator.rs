use smallvec::SmallVec;
use std::cmp::Ordering;
use std::sync::Arc;

use crate::error::SlateDBError;
use crate::iter::{RowEntryIterator, TrackedRowEntryIterator};
use crate::types::ValueDeletable::Tombstone;
use crate::types::{RowEntry, ValueDeletable};
use slatedb_common::metrics::CounterFn;

/// Counters for expired entries purged by [`RetentionIterator`], split by
/// `entry_type` label.
///
/// - `entry_type="value"`: expired value entries rewritten as tombstones. A
///   user-written `CompactionFilter` can't observe the rewrite (the tombstone
///   reaches the filter with `expire_ts: None`, indistinguishable from one the
///   user wrote), so the counter surfaces it.
/// - `entry_type="merge"`: expired merge entries skipped by the iterator
///   (no tombstone is written).
#[derive(Clone)]
pub(crate) struct RetentionMetrics {
    pub(crate) expired_entries_purged_value: Arc<dyn CounterFn>,
    pub(crate) expired_entries_purged_merge: Arc<dyn CounterFn>,
}

/// Filters key versions by snapshot sequence and handles expired entries and tombstones.
///
/// The upstream iterator must return keys in ascending order and versions newest first.
pub(crate) struct RetentionIterator<T: RowEntryIterator> {
    /// The upstream iterator providing entries in decreasing order of sequence numbers
    inner: T,
    /// Buffer for collecting and processing multiple versions of the same key
    buffer: RetentionBuffer,
    /// Whether to filter out tombstones
    filter_tombstone: bool,
    /// The current timestamp when the compaction started. This is a local timestamp,
    /// and used on handling expired entries.
    compaction_start_ts: i64,
    /// Optional counters for observing expire_ts-driven decisions. Populated on
    /// the compaction path; `None` on the flush path.
    metrics: Option<RetentionMetrics>,
}

impl<T: RowEntryIterator> RetentionIterator<T> {
    /// Creates a new retention iterator with the specified retention policy
    pub(crate) async fn new(
        inner: T,
        retention_min_seq: Option<u64>,
        filter_tombstone: bool,
        compaction_start_ts: i64,
        metrics: Option<RetentionMetrics>,
    ) -> Result<Self, SlateDBError> {
        Ok(Self {
            inner,
            filter_tombstone,
            compaction_start_ts,
            metrics,
            buffer: RetentionBuffer::new(retention_min_seq),
        })
    }

    /// Apply these rules after `RetentionBuffer::push` selects versions for snapshots and merges.
    ///
    /// - Convert expired values to tombstones and drop expired merge entries.
    /// - Remove trailing tombstones when `filter_tombstone` is true.
    fn apply_retention_filter(
        versions: &mut CurrentVersions,
        compaction_start_ts: i64,
        filter_tombstone: bool,
        metrics: Option<&RetentionMetrics>,
    ) {
        versions.retain_mut(|entry| {
            if entry.expire_ts.is_some_and(|ts| ts <= compaction_start_ts) {
                if matches!(entry.value, ValueDeletable::Merge(_)) {
                    if let Some(metrics) = metrics {
                        metrics.expired_entries_purged_merge.increment(1);
                    }
                    return false;
                }
                // Hide older values in other SSTs.
                if let Some(metrics) = metrics {
                    metrics.expired_entries_purged_value.increment(1);
                }
                entry.value = Tombstone;
                entry.expire_ts = None;
            }

            true
        });

        if filter_tombstone {
            while versions
                .last()
                .is_some_and(|entry| entry.value.is_tombstone())
            {
                versions.pop();
            }
        }
    }
}

impl<T: RowEntryIterator> RowEntryIterator for RetentionIterator<T> {
    async fn init(&mut self) -> Result<(), SlateDBError> {
        self.inner.init().await?;
        Ok(())
    }

    /// Retrieves the next entry from the retention iterator
    ///
    /// This method implements a state machine that:
    /// 1. Collects the required versions of the current key from the upstream iterator
    /// 2. Applies retention filtering to the collected versions
    /// 3. Returns filtered entries one by one in sequence number order (newest first)
    ///
    /// The state machine ensures efficient processing by batching operations for each key.
    async fn next(&mut self) -> Result<Option<RowEntry>, SlateDBError> {
        loop {
            match self.buffer.state() {
                RetentionBufferState::NeedPush => {
                    // Fetch next entry from upstream iterator
                    let entry = match self.inner.next().await? {
                        Some(entry) => entry,
                        None => {
                            // No more entries from upstream, mark end of input
                            self.buffer.mark_end_of_input();
                            continue;
                        }
                    };

                    // Add entry to buffer (may trigger state change if key changes)
                    self.buffer.push(entry);
                }
                RetentionBufferState::NeedPopAndContinue => {
                    // Return next filtered entry, continue processing current key
                    match self.buffer.pop() {
                        Some(entry) => return Ok(Some(entry)),
                        None => continue, // Buffer empty, need to collect more entries
                    }
                }
                RetentionBufferState::NeedPopAndQuit => {
                    // Return next filtered entry, no more entries available
                    return Ok(self.buffer.pop());
                }
                RetentionBufferState::NeedProcess => {
                    // Apply retention filtering to collected versions
                    let compaction_start_ts = self.compaction_start_ts;
                    let filter_tombstone = self.filter_tombstone;
                    let metrics = self.metrics.as_ref();
                    self.buffer.process_retention(|versions| {
                        Self::apply_retention_filter(
                            versions,
                            compaction_start_ts,
                            filter_tombstone,
                            metrics,
                        )
                    });
                }
            }
        }
    }

    /// Seeks to the specified key in the upstream iterator
    ///
    /// Clears the internal buffer and resets the iterator state to begin processing
    /// from the specified key position.
    async fn seek(&mut self, next_key: &[u8]) -> Result<(), SlateDBError> {
        self.buffer.clear();
        self.inner.seek(next_key).await?;
        Ok(())
    }
}

impl<T: TrackedRowEntryIterator> TrackedRowEntryIterator for RetentionIterator<T> {
    fn bytes_processed(&self) -> u64 {
        self.inner.bytes_processed()
    }
}

/// Store one version inline and reuse heap storage across multi-version keys.
type CurrentVersions = SmallVec<[RowEntry; 1]>;

/// Reuse storage for short histories. Release larger allocations after each key.
const MAX_RETAINED_VERSIONS: usize = 64;

struct RetentionBuffer {
    /// Collect versions newest first. Reverse them for emission so the newest version is last.
    current_versions: CurrentVersions,
    /// The oldest active snapshot, or None if no snapshot needs older versions.
    retention_min_seq: Option<u64>,
    /// Check input order even when we discard a version.
    last_input_seq: u64,
    /// The first entry of the next key (if available). This is used to note the current key has
    /// been exhausted, and await to process the current key versions.
    next: Option<RowEntry>,
    /// After the current key versions have been exhausted, process_retention will be called, and
    /// this flag will be set to true.
    processed: bool,
    /// Whether the upstream iterator has reached end of input.
    end_of_input: bool,
}

/// This enum drives the behavior of the retention iterator's main loop, determining what action
/// should be taken next.
#[allow(clippy::enum_variant_names)]
#[derive(Debug)]
enum RetentionBufferState {
    /// Need to fetch and push the next entry from upstream iterator.
    NeedPush,
    /// Need to pop the next filtered entry and continue processing current key
    NeedPopAndContinue,
    /// Need to pop the next filtered entry and quit (end of input reached)
    NeedPopAndQuit,
    /// Need to apply retention filtering to collected versions
    NeedProcess,
}

impl RetentionBuffer {
    /// Creates a new empty retention buffer
    fn new(retention_min_seq: Option<u64>) -> Self {
        Self {
            retention_min_seq,
            last_input_seq: 0,
            current_versions: CurrentVersions::new(),
            next: None,
            processed: false,
            end_of_input: false,
        }
    }

    /// Determines the current state of the buffer state machine
    ///
    /// This method implements the state transition logic based on:
    /// - Whether current versions have been processed
    /// - Whether end of input has been reached
    /// - Whether a next entry is available
    ///
    /// # Returns
    /// The current state indicating what action should be taken next
    fn state(&self) -> RetentionBufferState {
        if self.processed {
            if self.end_of_input {
                return RetentionBufferState::NeedPopAndQuit;
            } else {
                return RetentionBufferState::NeedPopAndContinue;
            }
        }
        if self.end_of_input || self.next.is_some() {
            return RetentionBufferState::NeedProcess;
        }
        RetentionBufferState::NeedPush
    }

    fn release_excess_capacity(&mut self) {
        if self.current_versions.capacity() > MAX_RETAINED_VERSIONS {
            self.current_versions = CurrentVersions::new();
        }
    }

    /// Clears the buffer and resets all state flags
    ///
    /// Called when seeking to a new position in the iterator.
    fn clear(&mut self) {
        self.current_versions.clear();
        self.release_excess_capacity();
        self.next = None;
        self.processed = false;
        self.end_of_input = false;
    }

    /// Marks that the upstream iterator has reached end of input
    ///
    /// This triggers state transitions to handle the final processing of remaining entries.
    fn mark_end_of_input(&mut self) {
        self.end_of_input = true;
    }

    /// Keep versions above the oldest snapshot and the first base at or below it.
    /// Without snapshots, stop at the first base.
    fn push(&mut self, entry: RowEntry) {
        debug_assert!(!self.processed && self.next.is_none());
        let previous_seq = std::mem::replace(&mut self.last_input_seq, entry.seq);
        if let Some(last) = self.current_versions.last() {
            let order = last.key.cmp(&entry.key);
            assert_ne!(order, Ordering::Greater, "keys must be in ascending order");
            if order == Ordering::Less {
                self.next = Some(entry);
                return;
            }
            assert!(
                previous_seq > entry.seq,
                "sequences must strictly decrease for a key"
            );
            // A snapshot can fall between two versions of a key.
            // 1. Write a = 'v0' (seq=1).
            // 2. Write a = 'v1' (seq=2).
            // 3. Write b = 'v2' (seq=3), then create snapshot s1.
            // 4. Delete a (seq=4).
            // 5. Compact with retention_min_seq=3.
            //
            // Keep the tombstone (seq=4) and 'v1' (seq=2). Drop 'v0' (seq=1).
            // Snapshot s1 needs 'v1', the first value at or below its sequence.
            //
            // Even an expired value hides older versions. A merge still needs its base.
            if self
                .retention_min_seq
                .is_none_or(|min_seq| last.seq <= min_seq)
                && !matches!(last.value, ValueDeletable::Merge(_))
            {
                return;
            }
        }
        self.current_versions.push(entry);
    }

    fn process_retention(&mut self, filter: impl FnOnce(&mut CurrentVersions)) {
        debug_assert!(!self.processed);
        filter(&mut self.current_versions);
        // Pop the newest version first without shifting the remaining entries.
        self.current_versions.reverse();
        self.processed = true;
    }

    fn pop(&mut self) -> Option<RowEntry> {
        let entry = self.current_versions.pop();
        if self.current_versions.is_empty() {
            self.release_excess_capacity();
        }
        if entry.is_some() {
            return entry;
        }
        if let Some(next) = self.next.take() {
            self.current_versions.push(next);
            self.processed = false;
        } else {
            debug_assert!(self.end_of_input);
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::RowEntry;
    use rstest::rstest;

    #[test]
    fn large_histories_release_storage_on_drain_and_clear() {
        let mut buffer = RetentionBuffer::new(Some(0));
        for drain in [true, false] {
            for seq in (0..=MAX_RETAINED_VERSIONS as u64).rev() {
                buffer.push(RowEntry::new_value(b"k", b"v", seq));
            }
            assert!(buffer.current_versions.capacity() > MAX_RETAINED_VERSIONS);
            if drain {
                buffer.mark_end_of_input();
                buffer.process_retention(|_| {});
                for _ in 0..=MAX_RETAINED_VERSIONS {
                    assert!(buffer.pop().is_some());
                }
                assert!(!buffer.current_versions.spilled());
            }
            buffer.clear();
            assert!(!buffer.current_versions.spilled());
        }
    }

    #[test]
    fn obsolete_versions_stay_out_of_the_buffer() {
        let mut buffer = RetentionBuffer::new(Some(1_000));
        for seq in (0..=1_000).rev() {
            buffer.push(RowEntry::new_value(b"k", b"v", seq));
        }
        assert_eq!(buffer.current_versions.len(), 1);
        assert!(!buffer.current_versions.spilled());
    }

    #[test]
    #[should_panic(expected = "keys must be in ascending order")]
    fn rejects_decreasing_keys() {
        let mut buffer = RetentionBuffer::new(None);
        buffer.push(RowEntry::new_tombstone(b"b", 1));
        buffer.push(RowEntry::new_tombstone(b"a", 1));
    }

    #[test]
    #[should_panic(expected = "sequences must strictly decrease for a key")]
    fn rejects_duplicate_sequences_for_the_same_key() {
        let mut buffer = RetentionBuffer::new(None);
        buffer.push(RowEntry::new_value(b"k", b"v", 1));
        buffer.push(RowEntry::new_tombstone(b"k", 1));
    }

    #[test]
    #[should_panic(expected = "sequences must strictly decrease")]
    fn rejects_increasing_sequences_after_discard() {
        let mut buffer = RetentionBuffer::new(None);
        for seq in [3, 1, 2] {
            buffer.push(RowEntry::new_tombstone(b"k", seq));
        }
    }

    #[tokio::test]
    async fn single_versions_stay_inline_and_multiple_versions_reuse_capacity() {
        use crate::test_utils::TestIterator;

        let inner = TestIterator::new()
            .with_entry(b"a", b"single", 10)
            .with_entry(b"b", b"new", 9)
            .with_entry(b"b", b"old", 8)
            .with_entry(b"c", b"new", 7)
            .with_entry(b"c", b"old", 6);
        let mut iter = RetentionIterator::new(inner, Some(0), false, 0, None)
            .await
            .unwrap();

        iter.init().await.unwrap();
        assert_eq!(iter.next().await.unwrap().unwrap().seq, 10);
        assert!(!iter.buffer.current_versions.spilled());
        assert_eq!(iter.next().await.unwrap().unwrap().seq, 9);
        assert_eq!(iter.next().await.unwrap().unwrap().seq, 8);
        let storage = iter.buffer.current_versions.as_ptr();
        assert!(iter.buffer.current_versions.spilled());
        assert_eq!(iter.next().await.unwrap().unwrap().seq, 7);
        assert_eq!(iter.buffer.current_versions.as_ptr(), storage);
        assert_eq!(iter.next().await.unwrap().unwrap().seq, 6);
        assert!(iter.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn snapshot_keeps_merge_base_after_expiry_and_trims_trailing_tombstones() {
        use crate::test_utils::TestIterator;

        let latest = RowEntry::new_value(b"a", b"new", 9);
        let operand = RowEntry::new_merge(b"a", b"merge", 6);
        let base = RowEntry::new_value(b"a", b"base", 4);
        let inner = TestIterator::new()
            .with_row_entry(latest.clone())
            .with_row_entry(RowEntry::new_value(b"a", b"expired", 8).with_expire_ts(100))
            .with_row_entry(operand.clone())
            .with_row_entry(RowEntry::new_merge(b"a", b"expired", 5).with_expire_ts(99))
            .with_row_entry(base.clone())
            .with_entry(b"a", b"old", 3)
            .with_entry(b"b", b"live", 10)
            .with_row_entry(RowEntry::new_tombstone(b"b", 8))
            .with_row_entry(RowEntry::new_value(b"b", b"expired", 6).with_expire_ts(100))
            .with_entry(b"b", b"old", 2);
        let mut iter = RetentionIterator::new(inner, Some(7), true, 100, None)
            .await
            .unwrap();

        crate::test_utils::assert_iterator(
            &mut iter,
            vec![
                latest,
                RowEntry::new_tombstone(b"a", 8),
                operand,
                base,
                RowEntry::new_value(b"b", b"live", 10),
            ],
        )
        .await;
    }

    struct RetentionBufferTestCase {
        name: &'static str,
        build: fn() -> RetentionBuffer,
        expected_current_versions_len: usize,
        expected_has_next: bool,
        expected_processed: bool,
        expected_end_of_input: bool,
        expected_state: RetentionBufferState,
    }

    // Table-driven test for complex scenarios
    #[rstest]
    #[case(RetentionBufferTestCase {
        name: "empty_buffer",
        build: || RetentionBuffer::new(Some(0)),
        expected_current_versions_len: 0,
        expected_has_next: false,
        expected_processed: false,
        expected_end_of_input: false,
        expected_state: RetentionBufferState::NeedPush,
    })]
    #[case(RetentionBufferTestCase {
        name: "single_entry",
        build: || {
            let mut buffer = RetentionBuffer::new(Some(0));
            buffer.push(RowEntry::new_value(b"key1", b"value1", 1));
            buffer
        },
        expected_current_versions_len: 1,
        expected_has_next: false,
        expected_processed: false,
        expected_end_of_input: false,
        expected_state: RetentionBufferState::NeedPush,
    })]
    #[case(RetentionBufferTestCase {
        name: "key_transition",
        build: || {
            let mut buffer = RetentionBuffer::new(Some(0));
            buffer.push(RowEntry::new_value(b"key1", b"value1", 1));
            buffer.push(RowEntry::new_value(b"key2", b"value2", 2));
            buffer
        },
        expected_current_versions_len: 1,
        expected_has_next: true,
        expected_processed: false,
        expected_end_of_input: false,
        expected_state: RetentionBufferState::NeedProcess,
    })]
    #[case(RetentionBufferTestCase {
        name: "processed_state",
        build: || {
            let mut buffer = RetentionBuffer::new(Some(0));
            buffer.push(RowEntry::new_value(b"key1", b"value1", 1));
            buffer.process_retention(|_| {});
            buffer
        },
        expected_current_versions_len: 1,
        expected_has_next: false,
        expected_processed: true,
        expected_end_of_input: false,
        expected_state: RetentionBufferState::NeedPopAndContinue,
    })]
    #[case(RetentionBufferTestCase {
        name: "end_of_input_processed",
        build: || {
            let mut buffer = RetentionBuffer::new(Some(0));
            buffer.push(RowEntry::new_value(b"key1", b"value1", 1));
            buffer.mark_end_of_input();
            buffer.process_retention(|_| {});
            buffer
        },
        expected_current_versions_len: 1,
        expected_has_next: false,
        expected_processed: true,
        expected_end_of_input: true,
        expected_state: RetentionBufferState::NeedPopAndQuit,
    })]
    #[case(RetentionBufferTestCase {
        name: "multiple_versions_same_key",
        build: || {
            let mut buffer = RetentionBuffer::new(Some(0));
            buffer.push(RowEntry::new_value(b"key1", b"value3", 3));
            buffer.push(RowEntry::new_value(b"key1", b"value2", 2));
            buffer.push(RowEntry::new_value(b"key1", b"value1", 1));
            buffer
        },
        expected_current_versions_len: 3,
        expected_has_next: false,
        expected_processed: false,
        expected_end_of_input: false,
        expected_state: RetentionBufferState::NeedPush,
    })]
    #[case(RetentionBufferTestCase {
        name: "pop_operation",
        build: || {
            let mut buffer = RetentionBuffer::new(Some(0));
            buffer.push(RowEntry::new_value(b"key1", b"value2", 2));
            buffer.push(RowEntry::new_value(b"key1", b"value1", 1));
            buffer.process_retention(|_| {});
            buffer.pop(); // Execute pop operation in the build function
            buffer
        },
        expected_current_versions_len: 1,
        expected_has_next: false,
        expected_processed: true,
        expected_end_of_input: false,
        expected_state: RetentionBufferState::NeedPopAndContinue,
    })]
    #[case(RetentionBufferTestCase {
        name: "pop_last_of_multiple_versions",
        build: || {
            let mut buffer = RetentionBuffer::new(Some(0));
            buffer.push(RowEntry::new_value(b"key1", b"value2", 2));
            buffer.push(RowEntry::new_value(b"key1", b"value1", 1));
            buffer.process_retention(|_| {});
            buffer.pop();
            buffer.pop();
            buffer
        },
        expected_current_versions_len: 0,
        expected_has_next: false,
        expected_processed: true,
        expected_end_of_input: false,
        expected_state: RetentionBufferState::NeedPopAndContinue,
    })]
    #[case(RetentionBufferTestCase {
        name: "clear_operation",
        build: || {
            let mut buffer = RetentionBuffer::new(Some(0));
            buffer.push(RowEntry::new_value(b"key1", b"value1", 1));
            buffer.push(RowEntry::new_value(b"key2", b"value2", 2));
            buffer.process_retention(|_| {});
            buffer.mark_end_of_input();
            buffer.clear(); // Execute clear operation in the build function
            buffer
        },
        expected_current_versions_len: 0,
        expected_has_next: false,
        expected_processed: false,
        expected_end_of_input: false,
        expected_state: RetentionBufferState::NeedPush,
    })]
    #[case(RetentionBufferTestCase {
        name: "tombstone_entries",
        build: || {
            let mut buffer = RetentionBuffer::new(Some(0));
            buffer.push(RowEntry::new_tombstone(b"key1", 2));
            buffer.push(RowEntry::new_value(b"key1", b"value1", 1));
            buffer
        },
        expected_current_versions_len: 2,
        expected_has_next: false,
        expected_processed: false,
        expected_end_of_input: false,
        expected_state: RetentionBufferState::NeedPush,
    })]
    #[case(RetentionBufferTestCase {
        name: "merge_entries",
        build: || {
            let mut buffer = RetentionBuffer::new(Some(0));
            buffer.push(RowEntry::new_tombstone(b"key1", 3));
            buffer.push(RowEntry::new_merge(b"key1", b"merge1", 2));
            buffer.push(RowEntry::new_value(b"key1", b"value1", 1));
            buffer
        },
        expected_current_versions_len: 3,
        expected_has_next: false,
        expected_processed: false,
        expected_end_of_input: false,
        expected_state: RetentionBufferState::NeedPush,
    })]
    fn test_retention_buffer_table_driven(#[case] test_case: RetentionBufferTestCase) {
        let buffer = (test_case.build)();

        // Verify expected state
        assert_eq!(
            buffer.current_versions.len(),
            test_case.expected_current_versions_len,
            "Test case '{}': current_versions_len mismatch",
            test_case.name
        );
        assert_eq!(
            buffer.next.is_some(),
            test_case.expected_has_next,
            "Test case '{}': has_next mismatch",
            test_case.name
        );
        assert_eq!(
            buffer.processed, test_case.expected_processed,
            "Test case '{}': processed mismatch",
            test_case.name
        );
        assert_eq!(
            buffer.end_of_input, test_case.expected_end_of_input,
            "Test case '{}': end_of_input mismatch",
            test_case.name
        );

        // Check state using proper comparison
        let current_state = buffer.state();
        assert_eq!(
            std::mem::discriminant(&current_state),
            std::mem::discriminant(&test_case.expected_state),
            "Test case '{}': state mismatch, expected {:?}, got {:?}",
            test_case.name,
            test_case.expected_state,
            current_state
        );
    }

    #[cfg(feature = "test-util")]
    struct RetentionIteratorTestCase {
        name: &'static str,
        input_entries: Vec<RowEntry>,
        retention_min_seq: Option<u64>,
        compaction_start_ts: i64,
        expected_entries: Vec<RowEntry>,
        filter_tombstone: bool,
    }

    // Table-driven test for retention iterator scenarios
    #[rstest]
    #[case(RetentionIteratorTestCase {
        name: "empty_iterator",
        input_entries: vec![],
        retention_min_seq: None,
        compaction_start_ts: 1000,
        expected_entries: vec![],
        filter_tombstone: false,
    })]
    #[case(RetentionIteratorTestCase {
        name: "single_entry_kept",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(950),
        ],
        retention_min_seq: None,
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(950)
        ],
        filter_tombstone: false,
    })]
    #[case(RetentionIteratorTestCase {
        name: "single_old_entry_kept",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(500),
        ],
        retention_min_seq: None,
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(500),
        ],
        filter_tombstone: false,
    })]
    #[case(RetentionIteratorTestCase {
        name: "retain_all_versions_for_snapshot",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value3", 3).with_create_ts(950), // Latest
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(900),
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(850),
        ],
        retention_min_seq: Some(0),
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_value(b"key1", b"value3", 3).with_create_ts(950),
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(900),
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(850),
        ],
        filter_tombstone: false,
    })]
    #[case(RetentionIteratorTestCase {
        name: "tombstone_retains_snapshot_versions",
        input_entries: vec![
            RowEntry::new_tombstone(b"key1", 3).with_create_ts(950), // Latest
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(500),
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(850),
        ],
        retention_min_seq: Some(0),
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_tombstone(b"key1", 3).with_create_ts(950),
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(500),
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(850),
        ],
        filter_tombstone: false,
    })]
    #[case(RetentionIteratorTestCase {
        name: "merge_entries",
        input_entries: vec![
            RowEntry::new_merge(b"key1", b"merge3", 3).with_create_ts(950), // Latest
            RowEntry::new_merge(b"key1", b"merge2", 2).with_create_ts(500),
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(850),
        ],
        retention_min_seq: None,
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_merge(b"key1", b"merge3", 3).with_create_ts(950),
            RowEntry::new_merge(b"key1", b"merge2", 2).with_create_ts(500),
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(850),
        ],
        filter_tombstone: false,
    })]
    #[case(RetentionIteratorTestCase {
        name: "keep_latest_without_snapshot",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value3", 3).with_create_ts(1000),
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(999),
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(998),
        ],
        retention_min_seq: None,
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_value(b"key1", b"value3", 3).with_create_ts(1000), // Latest always kept
        ],
        filter_tombstone: false,
    })]
    // Test cases for expire_ts handling
    #[case(RetentionIteratorTestCase {
        name: "expired_entry_converted_to_tombstone",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(950).with_expire_ts(900), // Expired
        ],
        retention_min_seq: None,
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_tombstone(b"key1", 1).with_create_ts(950), // Converted to tombstone
        ],
        filter_tombstone: false,
    })]
    #[case(RetentionIteratorTestCase {
        name: "not_expired_entry_kept_as_is",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(950).with_expire_ts(1100), // Not expired
        ],
        retention_min_seq: None,
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(950).with_expire_ts(1100), // Kept as is
        ],
        filter_tombstone: false,
    })]
    #[case(RetentionIteratorTestCase {
        name: "mixed_expired_and_not_expired_entries",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value3", 3).with_create_ts(950).with_expire_ts(1100), // Not expired
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(900).with_expire_ts(950), // Expired
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(850).with_expire_ts(1200), // Not expired
        ],
        retention_min_seq: Some(0),
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_value(b"key1", b"value3", 3).with_create_ts(950).with_expire_ts(1100), // Not expired
            RowEntry::new_tombstone(b"key1", 2).with_create_ts(900), // Converted to tombstone
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(850).with_expire_ts(1200), // Not expired
        ],
        filter_tombstone: false,
    })]
    #[case(RetentionIteratorTestCase {
        name: "expire_ts_equals_compaction_start_ts",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(950).with_expire_ts(1000), // Expired (equal)
        ],
        retention_min_seq: None,
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_tombstone(b"key1", 1).with_create_ts(950), // Converted to tombstone
        ],
        filter_tombstone: false,
    })]
    // Test cases for retention_min_seq handling
    #[case(RetentionIteratorTestCase {
        name: "retention_min_seq_basic",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value3", 30).with_create_ts(950),
            RowEntry::new_value(b"key1", b"value2", 20).with_create_ts(900),
            RowEntry::new_value(b"key1", b"value1", 10).with_create_ts(850),
        ],
        retention_min_seq: Some(25),
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_value(b"key1", b"value3", 30).with_create_ts(950),
            RowEntry::new_value(b"key1", b"value2", 20).with_create_ts(900), // Kept (boundary value for snapshots)
            // value1 filtered out because it's older than the boundary
        ],
        filter_tombstone: false,
    })]
    // Test cases for filter_tombstone: true (contrasting with existing cases)
    #[case(RetentionIteratorTestCase {
        name: "expired_entry_converted_to_tombstone_filter_tombstone_true",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(950).with_expire_ts(900), // Expired
        ],
        retention_min_seq: None,
        compaction_start_ts: 1000,
        expected_entries: vec![
            // Tombstone filtered out, so no entries remain
        ],
        filter_tombstone: true, // Converted tombstone filtered out
    })]
    #[case(RetentionIteratorTestCase {
        name: "tombstone_tail_filtered_out",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value3", 3).with_create_ts(950), // Latest
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(900), // Middle value
            RowEntry::new_tombstone(b"key1", 1).with_create_ts(850), // Tombstone at end (oldest)
        ],
        retention_min_seq: Some(0),
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_value(b"key1", b"value3", 3).with_create_ts(950),
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(900),
            // Tombstone at end filtered out
        ],
        filter_tombstone: true, // Tombstone at end filtered out
    })]
    #[case(RetentionIteratorTestCase {
        name: "all_tombstones_filtered_out",
        input_entries: vec![
            RowEntry::new_tombstone(b"key1", 3).with_create_ts(950), // Latest is tombstone
            RowEntry::new_tombstone(b"key1", 2).with_create_ts(900), // Second tombstone
            RowEntry::new_tombstone(b"key1", 1).with_create_ts(850), // Third tombstone
        ],
        retention_min_seq: Some(0),
        compaction_start_ts: 1000,
        expected_entries: vec![
            // All tombstones filtered out, so no entries remain
        ],
        filter_tombstone: true, // All tombstones filtered out
    })]
    #[case(RetentionIteratorTestCase {
        name: "mixed_expired_and_not_expired_entries_filter_tombstone_true",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value3", 3).with_create_ts(950).with_expire_ts(1100), // Not expired
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(900).with_expire_ts(950), // Expired
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(850).with_expire_ts(1200), // Not expired
        ],
        retention_min_seq: Some(0),
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_value(b"key1", b"value3", 3).with_create_ts(950).with_expire_ts(1100), // Not expired
            // Keep the tombstone between retained values.
            RowEntry::new_tombstone(b"key1", 2).with_create_ts(900),
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(850).with_expire_ts(1200), // Not expired
        ],
        filter_tombstone: true, // tombstone is not in the tail, so not filtered out
    })]
    #[case(RetentionIteratorTestCase {
        name: "filter_out_expired_merge_entries",
        input_entries: vec![
            RowEntry::new_merge(b"key1", b"value3", 3).with_create_ts(950).with_expire_ts(1100), // Not expired
            RowEntry::new_merge(b"key1", b"value2", 2).with_create_ts(900).with_expire_ts(950), // Expired
            RowEntry::new_merge(b"key1", b"value1", 1).with_create_ts(850).with_expire_ts(1200), // Not expired
        ],
        retention_min_seq: None,
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_merge(b"key1", b"value3", 3).with_create_ts(950).with_expire_ts(1100), // Not expired
            RowEntry::new_merge(b"key1", b"value1", 1).with_create_ts(850).with_expire_ts(1200), // Not expired
        ],
        filter_tombstone: false,
    })]
    #[case(RetentionIteratorTestCase {
        name: "retain_up_to_first_non_merge_entry",
        input_entries: vec![
            RowEntry::new_merge(b"key1", b"value5", 5).with_create_ts(1050),
            RowEntry::new_merge(b"key1", b"value4", 4).with_create_ts(1000),
            RowEntry::new_merge(b"key1", b"value3", 3).with_create_ts(950),
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(900),
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(850),
        ],
        retention_min_seq: None,
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_merge(b"key1", b"value5", 5).with_create_ts(1050),
            RowEntry::new_merge(b"key1", b"value4", 4).with_create_ts(1000),
            RowEntry::new_merge(b"key1", b"value3", 3).with_create_ts(950),
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(900),
        ],
        filter_tombstone: false,
    })]
    #[case(RetentionIteratorTestCase {
        name: "retain_up_to_first_non_merge_entry_when_seq_num_provided",
        input_entries: vec![
            RowEntry::new_value(b"key1", b"value5", 5).with_create_ts(1050),
            RowEntry::new_merge(b"key1", b"value4", 4).with_create_ts(1000),
            RowEntry::new_merge(b"key1", b"value3", 3).with_create_ts(950),
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(900),
            RowEntry::new_value(b"key1", b"value1", 1).with_create_ts(850),
        ],
        retention_min_seq: Some(4),
        compaction_start_ts: 1000,
        expected_entries: vec![
            RowEntry::new_value(b"key1", b"value5", 5).with_create_ts(1050),
            RowEntry::new_merge(b"key1", b"value4", 4).with_create_ts(1000),
            RowEntry::new_merge(b"key1", b"value3", 3).with_create_ts(950),
            RowEntry::new_value(b"key1", b"value2", 2).with_create_ts(900),
        ],
        filter_tombstone: false,
    })]
    #[cfg(feature = "test-util")]
    #[tokio::test]
    async fn test_retention_iterator_table_driven(#[case] test_case: RetentionIteratorTestCase) {
        use crate::test_utils::TestIterator;

        let inner = test_case
            .input_entries
            .into_iter()
            .fold(TestIterator::new(), TestIterator::with_row_entry);
        let mut iter = RetentionIterator::new(
            inner,
            test_case.retention_min_seq,
            test_case.filter_tombstone,
            test_case.compaction_start_ts,
            None,
        )
        .await
        .unwrap();
        let mut actual_entries = Vec::new();
        while let Some(entry) = iter.next().await.unwrap() {
            actual_entries.push(entry);
        }

        assert_eq!(
            actual_entries.len(),
            test_case.expected_entries.len(),
            "Test case '{}': Expected {} entries, got {}",
            test_case.name,
            test_case.expected_entries.len(),
            actual_entries.len()
        );

        for (i, (actual, expected)) in actual_entries
            .iter()
            .zip(test_case.expected_entries.iter())
            .enumerate()
        {
            assert_eq!(
                actual.key, expected.key,
                "Test case '{}': Entry {} key mismatch",
                test_case.name, i
            );
            assert_eq!(
                actual.value, expected.value,
                "Test case '{}': Entry {} value mismatch",
                test_case.name, i
            );
            assert_eq!(
                actual.seq, expected.seq,
                "Test case '{}': Entry {} sequence number mismatch",
                test_case.name, i
            );
            assert_eq!(
                actual.create_ts, expected.create_ts,
                "Test case '{}': Entry {} create timestamp mismatch",
                test_case.name, i
            );
            assert_eq!(
                actual.expire_ts, expected.expire_ts,
                "Test case '{}': Entry {} expiry timestamp mismatch",
                test_case.name, i
            );
        }
    }

    #[cfg(feature = "test-util")]
    #[rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn test_seek_clears_single_and_multiple_versions(#[case] multiple: bool) {
        use crate::test_utils::TestIterator;

        let mut inner = TestIterator::new().with_entry(b"a", b"new", 3);
        if multiple {
            inner = inner.with_entry(b"a", b"old", 2);
        }
        inner = inner.with_entry(b"b", b"b", 4).with_entry(b"c", b"c", 5);
        let mut iter = RetentionIterator::new(inner, Some(0), false, 1000, None)
            .await
            .unwrap();
        assert_eq!(
            iter.next().await.unwrap().unwrap().value,
            ValueDeletable::Value("new".into())
        );
        iter.seek(b"c").await.unwrap();
        assert_eq!(
            iter.next().await.unwrap(),
            Some(RowEntry::new_value(b"c", b"c", 5))
        );
        assert!(iter.next().await.unwrap().is_none());
        assert!(iter.next().await.unwrap().is_none());
    }

    #[cfg(feature = "test-util")]
    mod expired_entries_metrics {
        use super::*;
        use crate::compactor::stats::{
            ENTRY_TYPE_LABEL, ENTRY_TYPE_MERGE, ENTRY_TYPE_VALUE, EXPIRED_ENTRIES_PURGED,
        };
        use crate::test_utils::TestIterator;
        use slatedb_common::metrics::{
            lookup_metric_with_labels, test_recorder_helper, DefaultMetricsRecorder,
        };
        use smallvec::smallvec;

        fn build_metrics() -> (Arc<DefaultMetricsRecorder>, RetentionMetrics) {
            let (recorder, helper) = test_recorder_helper();
            let metrics = RetentionMetrics {
                expired_entries_purged_value: helper
                    .counter(EXPIRED_ENTRIES_PURGED)
                    .labels(&[(ENTRY_TYPE_LABEL, ENTRY_TYPE_VALUE)])
                    .register(),
                expired_entries_purged_merge: helper
                    .counter(EXPIRED_ENTRIES_PURGED)
                    .labels(&[(ENTRY_TYPE_LABEL, ENTRY_TYPE_MERGE)])
                    .register(),
            };
            (recorder, metrics)
        }

        fn value_count(recorder: &DefaultMetricsRecorder) -> Option<i64> {
            lookup_metric_with_labels(
                recorder,
                EXPIRED_ENTRIES_PURGED,
                &[(ENTRY_TYPE_LABEL, ENTRY_TYPE_VALUE)],
            )
        }

        fn merge_count(recorder: &DefaultMetricsRecorder) -> Option<i64> {
            lookup_metric_with_labels(
                recorder,
                EXPIRED_ENTRIES_PURGED,
                &[(ENTRY_TYPE_LABEL, ENTRY_TYPE_MERGE)],
            )
        }

        proptest::proptest! {
            #[test]
            fn early_discard_matches_full_history(
                rows in proptest::collection::btree_map(0u64..48, 0..5u8, 0..48),
                snapshot in proptest::option::of(0u64..49),
                trim in proptest::bool::ANY,
            ) {
                let mut buffer = RetentionBuffer::new(snapshot);
                let mut history = Vec::new();
                for (seq, kind) in rows.into_iter().rev() {
                    let entry = match kind {
                        0 => RowEntry::new_value(b"k", b"v", seq),
                        1 => RowEntry::new_value(b"k", b"v", seq).with_expire_ts(100),
                        2 => RowEntry::new_merge(b"k", b"m", seq),
                        3 => RowEntry::new_merge(b"k", b"m", seq).with_expire_ts(99),
                        _ => RowEntry::new_tombstone(b"k", seq),
                    };
                    history.push(entry.clone());
                    buffer.push(entry);
                }

                let mut expected = Vec::new();
                let (mut values, mut merges) = (0, 0);
                for mut entry in history {
                    if entry.expire_ts.is_some_and(|ts| ts <= 100) {
                        if matches!(entry.value, ValueDeletable::Merge(_)) {
                            merges += 1;
                            continue;
                        }
                        values += 1;
                        entry = RowEntry::new_tombstone(b"k", entry.seq);
                    }
                    let need_base = snapshot.is_some_and(|min| entry.seq > min)
                        || matches!(entry.value, ValueDeletable::Merge(_));
                    expected.push(entry);
                    if !need_base {
                        break;
                    }
                }
                if trim {
                    while expected.last().is_some_and(|e| e.value.is_tombstone()) {
                        expected.pop();
                    }
                }

                let (recorder, metrics) = build_metrics();
                RetentionIterator::<TestIterator>::apply_retention_filter(
                    &mut buffer.current_versions, 100, trim, Some(&metrics),
                );
                assert_eq!(buffer.current_versions.as_slice(), expected);
                assert_eq!(value_count(&recorder), Some(values));
                assert_eq!(merge_count(&recorder), Some(merges));
            }
        }

        #[rstest]
        #[case(false)]
        #[case(true)]
        #[tokio::test]
        async fn iterator_handles_key_transitions(#[case] filter_tombstone: bool) {
            let (recorder, metrics) = build_metrics();
            let inner = TestIterator::new()
                .with_row_entry(RowEntry::new_merge(b"a", b"expired", 1).with_expire_ts(1000))
                .with_row_entry(RowEntry::new_value(b"b", b"expired", 2).with_expire_ts(999))
                .with_entry(b"c", b"new", 30)
                .with_entry(b"c", b"boundary", 20)
                .with_row_entry(RowEntry::new_value(b"c", b"old", 10).with_expire_ts(500))
                .with_row_entry(RowEntry::new_merge(b"d", b"merge", 31))
                .with_row_entry(RowEntry::new_tombstone(b"e", 32))
                .with_row_entry(RowEntry::new_value(b"f", b"live", 33).with_expire_ts(1001));
            let mut iter =
                RetentionIterator::new(inner, Some(25), filter_tombstone, 1000, Some(metrics))
                    .await
                    .unwrap();
            let mut expected = vec![];
            if !filter_tombstone {
                expected.push(RowEntry::new_tombstone(b"b", 2));
            }
            expected.extend([
                RowEntry::new_value(b"c", b"new", 30),
                RowEntry::new_value(b"c", b"boundary", 20),
                RowEntry::new_merge(b"d", b"merge", 31),
            ]);
            if !filter_tombstone {
                expected.push(RowEntry::new_tombstone(b"e", 32));
            }
            expected.push(RowEntry::new_value(b"f", b"live", 33).with_expire_ts(1001));
            crate::test_utils::assert_iterator(&mut iter, expected).await;
            assert!(iter.next().await.unwrap().is_none());
            assert_eq!(value_count(recorder.as_ref()), Some(1));
            assert_eq!(merge_count(recorder.as_ref()), Some(1));
        }

        #[test]
        fn apply_retention_filter_increments_for_expired_value() {
            let (recorder, metrics) = build_metrics();
            let entry = RowEntry::new_value(b"k", b"v", 1).with_expire_ts(500);
            let mut filtered = smallvec![entry];

            RetentionIterator::<TestIterator>::apply_retention_filter(
                &mut filtered,
                1_000,
                false,
                Some(&metrics),
            );

            assert_eq!(filtered.len(), 1);
            let only = filtered.first().unwrap();
            assert!(
                matches!(only.value, Tombstone),
                "expired value should become a tombstone, got {:?}",
                only.value
            );
            assert!(
                only.expire_ts.is_none(),
                "tombstone should have expire_ts cleared"
            );
            assert_eq!(value_count(recorder.as_ref()), Some(1));
            assert_eq!(merge_count(recorder.as_ref()), Some(0));
        }

        #[test]
        fn apply_retention_filter_increments_for_expired_merge() {
            let (recorder, metrics) = build_metrics();
            let entry = RowEntry::new_merge(b"k", b"v", 1).with_expire_ts(500);
            let mut filtered = smallvec![entry];

            RetentionIterator::<TestIterator>::apply_retention_filter(
                &mut filtered,
                1_000,
                false,
                Some(&metrics),
            );

            assert!(filtered.is_empty(), "expired merge entry should be dropped");
            assert_eq!(merge_count(recorder.as_ref()), Some(1));
            assert_eq!(value_count(recorder.as_ref()), Some(0));
        }

        #[test]
        fn apply_retention_filter_no_increment_when_not_expired() {
            let (recorder, metrics) = build_metrics();
            let entry = RowEntry::new_value(b"k", b"v", 1).with_expire_ts(2_000);
            let mut filtered = smallvec![entry];

            RetentionIterator::<TestIterator>::apply_retention_filter(
                &mut filtered,
                1_000,
                false,
                Some(&metrics),
            );

            assert_eq!(filtered.len(), 1);
            assert_eq!(value_count(recorder.as_ref()), Some(0));
            assert_eq!(merge_count(recorder.as_ref()), Some(0));
        }

        #[test]
        fn apply_retention_filter_no_panic_when_metrics_none() {
            let mut filtered = smallvec![
                RowEntry::new_merge(b"k", b"v", 2).with_expire_ts(500),
                RowEntry::new_value(b"k", b"v", 1).with_expire_ts(500),
            ];
            RetentionIterator::<TestIterator>::apply_retention_filter(
                &mut filtered,
                1_000,
                false,
                None,
            );

            // merge dropped, value kept as tombstone
            assert_eq!(filtered.len(), 1);
            let kept = filtered.first().unwrap();
            assert!(matches!(kept.value, Tombstone));
        }
    }
}
