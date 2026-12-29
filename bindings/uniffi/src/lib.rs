mod admin;
mod block_transformer;
mod builder;
mod cancellation;
mod clock;
mod config;
mod db;
mod db_cache;
mod db_reader;
mod db_snapshot;
mod db_status_subscription;
mod db_transaction;
mod error;
mod filter_policy;
mod iterator;
mod logging;
mod merge_operator;
mod metrics;
mod object_store;
mod object_store_builder;
mod object_store_mirror;
mod runtime;
mod settings;
mod types;
mod validation;
mod wal_reader;
mod write_batch;
mod write_handle;

/// The core database type behind [`Db`].
pub(crate) type CoreDb = slatedb::Db<db_cache::CacheImpl>;

/// The core reader type behind [`DbReader`].
pub(crate) type CoreDbReader = slatedb::DbReader<db_cache::CacheImpl>;

/// The core iterator type behind [`DbIterator`].
pub(crate) type CoreDbIterator = slatedb::DbIterator<db_cache::CacheImpl>;

/// The core snapshot type behind [`DbSnapshot`].
pub(crate) type CoreDbSnapshot = slatedb::DbSnapshot<db_cache::CacheImpl>;

/// The core transaction type behind [`DbTransaction`].
pub(crate) type CoreDbTransaction = slatedb::DbTransaction<db_cache::CacheImpl>;

/// The core builder type behind [`DbBuilder`].
pub(crate) type CoreDbBuilder = slatedb::DbBuilder<String, db_cache::CacheImpl>;

/// The core builder type behind [`DbReaderBuilder`].
pub(crate) type CoreDbReaderBuilder = slatedb::DbReaderBuilder<String, db_cache::CacheImpl>;

/// Returns a core builder that uses the bindings' cache type.
pub(crate) fn core_db_builder(
    path: String,
    object_store: std::sync::Arc<dyn slatedb::object_store::ObjectStore>,
) -> CoreDbBuilder {
    slatedb::Db::builder(path, object_store)
        .map_db_cache(|cache| std::sync::Arc::new(db_cache::CacheImpl::Default(cache)))
}

/// Returns a core reader builder that uses the bindings' cache type.
pub(crate) fn core_db_reader_builder(
    path: String,
    object_store: std::sync::Arc<dyn slatedb::object_store::ObjectStore>,
) -> CoreDbReaderBuilder {
    slatedb::DbReader::builder(path, object_store)
        .map_db_cache(|cache| std::sync::Arc::new(db_cache::CacheImpl::Default(cache)))
}

pub use admin::Admin;
pub use block_transformer::BlockTransformer;
pub use builder::{AdminBuilder, CloneBuilder, DbBuilder, DbReaderBuilder};
pub use cancellation::CancellationToken;
pub use clock::SystemClock;
pub use config::{
    CloseOptions, CompactionWorkerOptions, CompactorOptions, DurabilityLevel, FlushOptions,
    FlushType, GarbageCollectorDirectoryOptions, GarbageCollectorOptions,
    GarbageCollectorScheduleOptions, IsolationLevel, IterationOrder, MergeOptions, PutOptions,
    ReadOptions, ReaderMode, ReaderOptions, ScanOptions, SstBlockSize, TracingOptions, Ttl,
    WriteOptions,
};
pub use db::Db;
pub use db_reader::DbReader;
pub use db_snapshot::DbSnapshot;
pub use db_status_subscription::DbStatusSubscription;
pub use db_transaction::DbTransaction;
pub use error::{
    BlockTransformerCallbackError, CloseReason, Error, MergeOperatorCallbackError,
    SegmentFilterCallbackError,
};
pub use filter_policy::{
    BloomFilterOptions, FilterContext, FilterPolicy, PrefixExtractor, PrefixTarget,
};
pub use iterator::DbIterator;
pub use logging::{init_logging, LogCallback, LogLevel, LogRecord};
pub use merge_operator::MergeOperator;
pub use metrics::{
    Counter, DefaultMetricsRecorder, Gauge, Histogram, HistogramMetricValue, Metric, MetricLabel,
    MetricValue, MetricsRecorder, UpDownCounter,
};
pub use object_store::ObjectStore;
pub use object_store_builder::{ObjectStoreBuilder, ObjectStoreType};
pub use object_store_mirror::{ObjectStoreMirrorBuilder, SegmentFilter};
pub use settings::Settings;
pub use types::{
    CacheTarget, Checkpoint, CloneSourceSpec, Compaction, CompactionSpec, CompactionStatus,
    CompactorStateView, CompressionCodec, DbStatus, ExternalDb, FilterFormat,
    IdentifiedObjectMetadata, KeyRange, KeyValue, ObjectMetadata, RowEntry, RowEntryKind, Segment,
    SegmentPrefix, SortedRun, SourceId, SsTableHandle, SsTableId, SsTableInfo, SsTableView,
    SstType, VersionedCompactions, VersionedManifest, WriteOp,
};
pub use wal_reader::{SlateDbWalIterator, SlateDbWalReader, SlateDbWalReaderOptions, WalRows};
pub use write_batch::WriteBatch;
pub use write_handle::WriteHandle;

uniffi::setup_scaffolding!("slatedb");
