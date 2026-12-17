//! Instruments object-store operations with recorder-backed metrics.
//!
//! The wrapper sits beneath `RetryingObjectStore` so each retry attempt is
//! counted separately.
//!
//! Every metric is tagged with two independent label dimensions:
//!
//! - [`ObjectStoreComponent`] — *who* is making the request (db, reader,
//!   admin, gc, compactor).
//! - [`ObjectStoreType`] — *which* store the request targets (main vs wal).
//!
//! A single component may interact with both stores (e.g. the `Db`
//! component writes to both the main store and a separate WAL store),
//! so each `InstrumentedObjectStore` instance is constructed with one
//! specific (component, type) pair. The cross-product of these two
//! dimensions lets operators slice metrics by either axis.
//!
//! Note: if the wrapped `ObjectStore` is itself a wrapper like
//! `slatedb_mirror::ObjectStoreMirror`, the metrics count the calls into that
//! wrapper, not the traffic it generates against the underlying store. A local
//! hit is counted as one request, and requests the wrapper makes internally to
//! fill a miss are not counted at all.

// `Instant` is intentionally used here for monotonic elapsed-time measurement.
// SlateDB's clock abstraction is for wall-clock timestamps, not request timing.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions,
};
use slatedb_common::expected_not_found::ExpectedNotFound;
use slatedb_common::metrics::{CounterFn, MetricsRecorderHelper};

use crate::utils::ObjectStoreType;

/// Which SlateDB component is issuing object store requests.
///
/// Used as a metric label to attribute storage I/O to the responsible
/// subsystem.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ObjectStoreComponent {
    /// The core database (writes WAL/manifest, reads during open/recovery).
    Db,
    /// A read-only database reader.
    Reader,
    /// Administrative operations.
    Admin,
    /// The garbage collector.
    Gc,
    /// The compactor.
    Compactor,
}

impl ObjectStoreComponent {
    fn as_str(self) -> &'static str {
        match self {
            Self::Db => "db",
            Self::Reader => "reader",
            Self::Admin => "admin",
            Self::Gc => "gc",
            Self::Compactor => "compactor",
        }
    }
}

#[derive(Clone)]
pub(crate) struct InstrumentedObjectStore {
    inner: Arc<dyn ObjectStore>,
    stats: Arc<stats::ObjectStoreStats>,
}

impl InstrumentedObjectStore {
    /// Wraps an existing [`ObjectStore`] with per-request metrics recording.
    ///
    /// Every request through the returned store increments counters and
    /// records latency histograms, tagged with the given `component` and
    /// `store_type` labels.
    pub(crate) fn new(
        inner: Arc<dyn ObjectStore>,
        recorder: &MetricsRecorderHelper,
        component: ObjectStoreComponent,
        store_type: ObjectStoreType,
    ) -> Self {
        Self {
            inner,
            stats: Arc::new(stats::ObjectStoreStats::new(
                recorder, component, store_type,
            )),
        }
    }
}

impl std::fmt::Display for InstrumentedObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "InstrumentedObjectStore({})", self.inner)
    }
}

impl std::fmt::Debug for InstrumentedObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InstrumentedObjectStore").finish()
    }
}

struct InstrumentedMultipartUpload {
    inner: Box<dyn MultipartUpload>,
    stats: Arc<stats::ObjectStoreStats>,
}

impl std::fmt::Debug for InstrumentedMultipartUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InstrumentedMultipartUpload").finish()
    }
}

#[async_trait]
impl MultipartUpload for InstrumentedMultipartUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        let start = Instant::now();
        let stats = Arc::clone(&self.stats);
        self.inner
            .put_part(data)
            .map(move |result| {
                stats.multipart_part.record(start.elapsed(), result.is_ok());
                result
            })
            .boxed()
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let start = Instant::now();
        let result = self.inner.complete().await;
        self.stats
            .multipart_complete
            .record(start.elapsed(), result.is_ok());
        result
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await
    }
}

/// Counts the payload bytes of a GET as the caller reads them.
///
/// A stream payload counts each chunk when the caller polls it, so a body that fails or that the
/// caller drops counts only the bytes received. A local file payload counts its full range.
fn count_read_bytes(mut result: GetResult, read_bytes: &Arc<dyn CounterFn>) -> GetResult {
    let read_bytes = Arc::clone(read_bytes);
    result.payload = match result.payload {
        GetResultPayload::Stream(stream) => GetResultPayload::Stream(
            stream
                .inspect(move |chunk| {
                    if let Ok(chunk) = chunk {
                        read_bytes.increment(chunk.len() as u64);
                    }
                })
                .boxed(),
        ),
        GetResultPayload::File(file, path) => {
            read_bytes.increment(result.range.end - result.range.start);
            GetResultPayload::File(file, path)
        }
    };
    result
}

/// The errors that the caller of a GET expects as normal answers. The metrics do not count
/// them as errors.
#[derive(Debug, Clone, Copy, PartialEq)]
struct ExpectedGetErrors {
    /// `true` if the caller marked the GET with [`ExpectedNotFound`].
    not_found: bool,
    /// `true` if the GET set `if_none_match` or `if_modified_since`. The metrics count a
    /// `NotModified` for an unconditional GET as an error.
    not_modified: bool,
}

impl ExpectedGetErrors {
    fn from_options(options: &GetOptions) -> Self {
        Self {
            not_found: options.extensions.get::<ExpectedNotFound>().is_some(),
            not_modified: options.if_none_match.is_some() || options.if_modified_since.is_some(),
        }
    }

    /// Whether the GET counts as successful in the metrics.
    fn is_successful(&self, result: &object_store::Result<GetResult>) -> bool {
        match result {
            Ok(_) => true,
            Err(object_store::Error::NotModified { .. }) => self.not_modified,
            Err(object_store::Error::NotFound { .. }) => self.not_found,
            Err(_) => false,
        }
    }
}

#[async_trait]
impl ObjectStore for InstrumentedObjectStore {
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let (metric, read_bytes) = if options.head {
            (&self.stats.head, None)
        } else if options.range.is_some() {
            (
                &self.stats.get_range,
                Some(&self.stats.get_range_read_bytes),
            )
        } else {
            (&self.stats.get, Some(&self.stats.get_read_bytes))
        };
        let expected_errors = ExpectedGetErrors::from_options(&options);
        let start = Instant::now();
        let result = self.inner.get_opts(location, options).await;
        metric.record(start.elapsed(), expected_errors.is_successful(&result));
        match (result, read_bytes) {
            (Ok(result), Some(read_bytes)) => Ok(count_read_bytes(result, read_bytes)),
            (result, _) => result,
        }
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        let start = Instant::now();
        let result = self.inner.get_ranges(location, ranges).await;
        self.stats
            .get_ranges
            .record(start.elapsed(), result.is_ok());
        if let Ok(parts) = &result {
            let len: usize = parts.iter().map(Bytes::len).sum();
            self.stats.get_ranges_read_bytes.increment(len as u64);
        }
        result
    }

    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let start = Instant::now();
        let result = self.inner.put_opts(location, payload, opts).await;
        self.stats.put.record(start.elapsed(), result.is_ok());
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let start = Instant::now();
        let result = self.inner.put_multipart_opts(location, opts).await;
        self.stats
            .multipart_init
            .record(start.elapsed(), result.is_ok());
        result.map(|inner| {
            Box::new(InstrumentedMultipartUpload {
                inner,
                stats: Arc::clone(&self.stats),
            }) as Box<dyn MultipartUpload>
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let stats = Arc::clone(&self.stats);
        let inner = Arc::clone(&self.inner);
        locations
            .then(move |loc| {
                let stats = Arc::clone(&stats);
                let inner = Arc::clone(&inner);
                async move {
                    let loc = loc?;
                    let start = Instant::now();
                    let result = inner.delete(&loc).await;
                    stats.delete.record(start.elapsed(), result.is_ok());
                    result.map(|_| loc)
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.stats.list.increment(1);
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.stats.list_with_offset.increment(1);
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let start = Instant::now();
        let result = self.inner.list_with_delimiter(prefix).await;
        self.stats
            .list_with_delimiter
            .record(start.elapsed(), result.is_ok());
        result
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

pub mod stats {
    use std::sync::Arc;
    use std::time::Duration;

    use slatedb_common::metrics::{
        CounterFn, HistogramFn, MetricsRecorderHelper, LATENCY_BOUNDARIES,
    };

    use crate::instrumented_object_store::ObjectStoreComponent;
    use crate::utils::ObjectStoreType;

    macro_rules! object_store_stat_name {
        ($suffix:expr) => {
            concat!("slatedb.object_store.", $suffix)
        };
    }

    pub const REQUEST_COUNT: &str = object_store_stat_name!("request_count");
    pub const ERROR_COUNT: &str = object_store_stat_name!("error_count");
    pub const REQUEST_DURATION_SECONDS: &str = object_store_stat_name!("request_duration_seconds");
    pub const READ_BYTES: &str = object_store_stat_name!("read_bytes");
    const REQUEST_COUNT_DESCRIPTION: &str = "Object store API requests";

    /// Pre-registered [`RequestMetrics`] for every object store API that
    /// SlateDB calls.
    ///
    /// One instance is created per `InstrumentedObjectStore`, so all
    /// metrics within a single `ObjectStoreStats` share the same
    /// (component, target) label pair. Each field corresponds to one
    /// object store API (e.g. `get`, `put`, `delete`).
    pub(crate) struct ObjectStoreStats {
        pub(crate) get: RequestMetrics,
        pub(crate) get_range: RequestMetrics,
        pub(crate) get_ranges: RequestMetrics,
        pub(crate) get_read_bytes: Arc<dyn CounterFn>,
        pub(crate) get_range_read_bytes: Arc<dyn CounterFn>,
        pub(crate) get_ranges_read_bytes: Arc<dyn CounterFn>,
        pub(crate) head: RequestMetrics,
        pub(crate) list: Arc<dyn CounterFn>,
        pub(crate) list_with_offset: Arc<dyn CounterFn>,
        pub(crate) list_with_delimiter: RequestMetrics,
        pub(crate) put: RequestMetrics,
        pub(crate) multipart_init: RequestMetrics,
        pub(crate) multipart_part: RequestMetrics,
        pub(crate) multipart_complete: RequestMetrics,
        pub(crate) delete: RequestMetrics,
    }

    impl ObjectStoreStats {
        pub(crate) fn new(
            recorder: &MetricsRecorderHelper,
            component: ObjectStoreComponent,
            store_type: ObjectStoreType,
        ) -> Self {
            Self {
                get: RequestMetrics::new(recorder, component, store_type, "get", "get"),
                get_range: RequestMetrics::new(recorder, component, store_type, "get", "get_range"),
                get_ranges: RequestMetrics::new(
                    recorder,
                    component,
                    store_type,
                    "get",
                    "get_ranges",
                ),
                get_read_bytes: read_bytes(recorder, component, store_type, "get"),
                get_range_read_bytes: read_bytes(recorder, component, store_type, "get_range"),
                get_ranges_read_bytes: read_bytes(recorder, component, store_type, "get_ranges"),
                head: RequestMetrics::new(recorder, component, store_type, "get", "head"),
                list: recorder
                    .counter(REQUEST_COUNT)
                    .description(REQUEST_COUNT_DESCRIPTION)
                    .labels(&get_labels(component, store_type, "get", "list"))
                    .register(),
                list_with_offset: recorder
                    .counter(REQUEST_COUNT)
                    .description(REQUEST_COUNT_DESCRIPTION)
                    .labels(&get_labels(
                        component,
                        store_type,
                        "get",
                        "list_with_offset",
                    ))
                    .register(),
                list_with_delimiter: RequestMetrics::new(
                    recorder,
                    component,
                    store_type,
                    "get",
                    "list_with_delimiter",
                ),
                put: RequestMetrics::new(recorder, component, store_type, "put", "put"),
                multipart_init: RequestMetrics::new(
                    recorder,
                    component,
                    store_type,
                    "put",
                    "multipart_init",
                ),
                multipart_part: RequestMetrics::new(
                    recorder,
                    component,
                    store_type,
                    "put",
                    "multipart_part",
                ),
                multipart_complete: RequestMetrics::new(
                    recorder,
                    component,
                    store_type,
                    "put",
                    "multipart_complete",
                ),
                delete: RequestMetrics::new(recorder, component, store_type, "delete", "delete"),
            }
        }
    }

    fn read_bytes(
        recorder: &MetricsRecorderHelper,
        component: ObjectStoreComponent,
        store_type: ObjectStoreType,
        api: &'static str,
    ) -> Arc<dyn CounterFn> {
        recorder
            .counter(READ_BYTES)
            .description("Payload bytes received from object store GET requests")
            .labels(&get_labels(component, store_type, "get", api))
            .register()
    }

    pub(crate) fn get_labels(
        component: ObjectStoreComponent,
        store_type: ObjectStoreType,
        op: &'static str,
        api: &'static str,
    ) -> [(&'static str, &'static str); 4] {
        [
            ("component", component.as_str()),
            ("store_type", store_type.as_str()),
            ("op", op),
            ("api", api),
        ]
    }

    /// Metrics for a single object store API (e.g. `get` or `put`).
    ///
    /// Each instance holds three pre-registered metric handles that
    /// share the same label set:
    /// - `request_count` — total calls (success + error).
    /// - `error_count` — failed calls only.
    /// - `duration_seconds` — latency histogram of every call.
    ///
    /// Call [`record`](Self::record) after each request to update all
    /// three atomically.
    pub(crate) struct RequestMetrics {
        request_count: Arc<dyn CounterFn>,
        error_count: Arc<dyn CounterFn>,
        duration_seconds: Arc<dyn HistogramFn>,
    }

    impl RequestMetrics {
        fn new(
            recorder: &MetricsRecorderHelper,
            component: ObjectStoreComponent,
            store_type: ObjectStoreType,
            op: &'static str,
            api: &'static str,
        ) -> Self {
            let labels = get_labels(component, store_type, op, api);

            Self {
                request_count: recorder
                    .counter(REQUEST_COUNT)
                    .description(REQUEST_COUNT_DESCRIPTION)
                    .labels(&labels)
                    .register(),
                error_count: recorder
                    .counter(ERROR_COUNT)
                    .description("Object store API request errors")
                    .labels(&labels)
                    .register(),
                duration_seconds: recorder
                    .histogram(REQUEST_DURATION_SECONDS, LATENCY_BOUNDARIES)
                    .description("Object store API request latency in seconds")
                    .labels(&labels)
                    .register(),
            }
        }

        pub(crate) fn record(&self, duration: Duration, success: bool) {
            self.request_count.increment(1);
            if !success {
                self.error_count.increment(1);
            }
            self.duration_seconds.record(duration.as_secs_f64());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use std::sync::Arc;

    use bytes::Bytes;
    use chrono::DateTime;
    use futures::StreamExt;
    use object_store::local::LocalFileSystem;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{
        Attributes, Extensions, GetOptions, GetResult, GetResultPayload, ObjectMeta, ObjectStore,
        ObjectStoreExt,
    };
    use rstest::rstest;
    use slatedb_common::clock::DefaultSystemClock;
    use slatedb_common::expected_not_found::ExpectedNotFound;
    use slatedb_common::metrics::{lookup_metric_with_labels, test_recorder_helper, MetricValue};

    use crate::instrumented_object_store::stats::{
        get_labels, ERROR_COUNT, READ_BYTES, REQUEST_COUNT, REQUEST_DURATION_SECONDS,
    };
    use crate::instrumented_object_store::{
        count_read_bytes, ExpectedGetErrors, InstrumentedObjectStore, ObjectStoreComponent,
    };
    use crate::retrying_object_store::RetryingObjectStore;
    use crate::test_utils::FlakyObjectStore;
    use crate::utils::ObjectStoreType;
    use slatedb_common::DbRand;

    fn histogram_count(
        recorder: &slatedb_common::metrics::DefaultMetricsRecorder,
        labels: &[(&str, &str)],
    ) -> Option<u64> {
        let snapshot = recorder.snapshot();
        snapshot
            .by_name_and_labels(REQUEST_DURATION_SECONDS, labels)
            .map(|metric| match &metric.value {
                MetricValue::Histogram { count, .. } => *count,
                other => panic!("expected histogram metric, got {other:?}"),
            })
    }

    #[tokio::test]
    async fn test_instrumented_object_store_records_get_put_delete_and_histograms() {
        // given:
        let (recorder, helper) = test_recorder_helper();
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store = InstrumentedObjectStore::new(
            inner,
            &helper,
            ObjectStoreComponent::Db,
            ObjectStoreType::Main,
        );
        let path = Path::from("a");

        // when:
        store.put(&path, "hello".into()).await.unwrap();
        let _ = store.get(&path).await.unwrap().bytes().await.unwrap();
        store.delete(&path).await.unwrap();
        let _ = store.list(None);

        // then:
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                REQUEST_COUNT,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "put",
                    "put"
                )
            ),
            Some(1)
        );
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                REQUEST_COUNT,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "get",
                    "list"
                )
            ),
            Some(1)
        );
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                REQUEST_COUNT,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "get",
                    "get"
                )
            ),
            Some(1)
        );
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                REQUEST_COUNT,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "delete",
                    "delete"
                ),
            ),
            Some(1)
        );
        assert_eq!(
            histogram_count(
                &recorder,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "put",
                    "put"
                )
            ),
            Some(1)
        );
        assert_eq!(
            histogram_count(
                &recorder,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "get",
                    "get"
                )
            ),
            Some(1)
        );
        assert_eq!(
            histogram_count(
                &recorder,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "delete",
                    "delete"
                )
            ),
            Some(1)
        );
    }

    #[tokio::test]
    async fn test_instrumented_object_store_records_read_bytes() {
        // given:
        let (recorder, helper) = test_recorder_helper();
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store = InstrumentedObjectStore::new(
            inner,
            &helper,
            ObjectStoreComponent::Db,
            ObjectStoreType::Main,
        );
        let path = Path::from("a");
        store.put(&path, "0123456789".into()).await.unwrap();
        let read_bytes = |api| {
            lookup_metric_with_labels(
                &recorder,
                READ_BYTES,
                &get_labels(ObjectStoreComponent::Db, ObjectStoreType::Main, "get", api),
            )
        };

        // when:
        store.get(&path).await.unwrap().bytes().await.unwrap();
        store.get_range(&path, 2..6).await.unwrap();
        store.get_ranges(&path, &[0..1, 3..5]).await.unwrap();
        store.head(&path).await.unwrap();
        store.get(&Path::from("missing")).await.unwrap_err();

        // then: a HEAD and a failed GET add no bytes
        assert_eq!(read_bytes("get"), Some(10));
        assert_eq!(read_bytes("get_range"), Some(4));
        assert_eq!(read_bytes("get_ranges"), Some(3));
    }

    #[tokio::test]
    async fn test_instrumented_object_store_records_file_payload_bytes() {
        // given: a local file store, which returns a file payload
        let (recorder, helper) = test_recorder_helper();
        let dir = tempfile::tempdir().unwrap();
        let inner: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let store = InstrumentedObjectStore::new(
            inner,
            &helper,
            ObjectStoreComponent::Db,
            ObjectStoreType::Main,
        );
        let path = Path::from("a");
        store.put(&path, "0123456789".into()).await.unwrap();

        // when:
        let result = store.get(&path).await.unwrap();
        assert!(matches!(result.payload, GetResultPayload::File(_, _)));
        assert_eq!(result.bytes().await.unwrap().len(), 10);

        // then:
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                READ_BYTES,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "get",
                    "get"
                ),
            ),
            Some(10)
        );
    }

    #[tokio::test]
    async fn test_count_read_bytes_counts_only_polled_chunks() {
        // given: a stream payload with two chunks and a failed chunk
        let (recorder, helper) = test_recorder_helper();
        let counter = helper.counter(READ_BYTES).register();
        let chunks: Vec<object_store::Result<Bytes>> = vec![
            Ok(Bytes::from_static(b"012")),
            Err(object_store::Error::NotImplemented {
                operation: "test".into(),
                implementer: "test".into(),
            }),
            Ok(Bytes::from_static(b"3456789")),
        ];
        let result = GetResult {
            payload: GetResultPayload::Stream(futures::stream::iter(chunks).boxed()),
            meta: ObjectMeta {
                location: Path::from("a"),
                last_modified: chrono::Utc::now(),
                size: 10,
                e_tag: None,
                version: None,
            },
            range: 0..10,
            attributes: Attributes::new(),
            extensions: Extensions::new(),
        };

        // when: the caller reads the first chunk and the failed chunk, then drops the stream
        let mut stream = count_read_bytes(result, &counter).into_stream();
        stream.next().await.unwrap().unwrap();
        stream.next().await.unwrap().unwrap_err();
        drop(stream);

        // then: only the bytes of the first chunk count
        assert_eq!(
            lookup_metric_with_labels(&recorder, READ_BYTES, &[]),
            Some(3)
        );
    }

    #[tokio::test]
    async fn test_instrumented_object_store_records_errors() {
        // given:
        let (recorder, helper) = test_recorder_helper();
        let flaky =
            Arc::new(FlakyObjectStore::new(Arc::new(InMemory::new()), 0).with_head_failures(1));
        let store = InstrumentedObjectStore::new(
            flaky,
            &helper,
            ObjectStoreComponent::Db,
            ObjectStoreType::Main,
        );

        // when:
        let err = store.head(&Path::from("missing")).await;

        // then:
        assert!(err.is_err());
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                REQUEST_COUNT,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "get",
                    "head"
                )
            ),
            Some(1)
        );
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                ERROR_COUNT,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "get",
                    "head"
                )
            ),
            Some(1)
        );
    }

    #[rstest]
    #[case::get("get")]
    #[case::head("head")]
    #[tokio::test]
    async fn test_instrumented_object_store_does_not_count_expected_not_found(
        #[case] api: &'static str,
    ) {
        // given:
        let (recorder, helper) = test_recorder_helper();
        let store = InstrumentedObjectStore::new(
            Arc::new(InMemory::new()),
            &helper,
            ObjectStoreComponent::Db,
            ObjectStoreType::Main,
        );
        let options = GetOptions {
            head: api == "head",
            ..options_with_expected_not_found()
        };

        // when:
        let result = store.get_opts(&Path::from("missing"), options).await;

        // then:
        assert!(matches!(result, Err(object_store::Error::NotFound { .. })));
        let labels = get_labels(ObjectStoreComponent::Db, ObjectStoreType::Main, "get", api);
        assert_eq!(
            lookup_metric_with_labels(&recorder, REQUEST_COUNT, &labels),
            Some(1)
        );
        assert_eq!(
            lookup_metric_with_labels(&recorder, ERROR_COUNT, &labels),
            Some(0)
        );
    }

    fn not_found() -> object_store::Error {
        object_store::Error::NotFound {
            path: "a".to_string(),
            source: "missing".into(),
        }
    }

    fn not_modified() -> object_store::Error {
        object_store::Error::NotModified {
            path: "a".to_string(),
            source: "unchanged".into(),
        }
    }

    fn generic() -> object_store::Error {
        object_store::Error::Generic {
            store: "test",
            source: "failed".into(),
        }
    }

    const NOTHING_EXPECTED: ExpectedGetErrors = ExpectedGetErrors {
        not_found: false,
        not_modified: false,
    };
    const NOT_FOUND_EXPECTED: ExpectedGetErrors = ExpectedGetErrors {
        not_found: true,
        not_modified: false,
    };
    const NOT_MODIFIED_EXPECTED: ExpectedGetErrors = ExpectedGetErrors {
        not_found: false,
        not_modified: true,
    };

    fn options_with_expected_not_found() -> GetOptions {
        let mut options = GetOptions::default();
        options.extensions.insert(ExpectedNotFound);
        options
    }

    #[rstest]
    #[case::plain(GetOptions::default(), NOTHING_EXPECTED)]
    #[case::expected_not_found(options_with_expected_not_found(), NOT_FOUND_EXPECTED)]
    #[case::if_none_match(
        GetOptions { if_none_match: Some("etag".to_string()), ..GetOptions::default() },
        NOT_MODIFIED_EXPECTED
    )]
    #[case::if_modified_since(
        GetOptions { if_modified_since: Some(DateTime::UNIX_EPOCH), ..GetOptions::default() },
        NOT_MODIFIED_EXPECTED
    )]
    #[case::if_match(
        GetOptions { if_match: Some("etag".to_string()), ..GetOptions::default() },
        NOTHING_EXPECTED
    )]
    fn test_expected_get_errors_from_options(
        #[case] options: GetOptions,
        #[case] expected: ExpectedGetErrors,
    ) {
        assert_eq!(ExpectedGetErrors::from_options(&options), expected);
    }

    #[rstest]
    #[case::unexpected_not_found(not_found(), NOTHING_EXPECTED, false)]
    #[case::expected_not_found(not_found(), NOT_FOUND_EXPECTED, true)]
    #[case::other_error_when_not_found_expected(generic(), NOT_FOUND_EXPECTED, false)]
    #[case::expected_not_modified(not_modified(), NOT_MODIFIED_EXPECTED, true)]
    #[case::unexpected_not_modified(not_modified(), NOTHING_EXPECTED, false)]
    fn test_expected_get_errors_is_successful(
        #[case] error: object_store::Error,
        #[case] expected: ExpectedGetErrors,
        #[case] successful: bool,
    ) {
        assert_eq!(expected.is_successful(&Err(error)), successful);
    }

    #[tokio::test]
    async fn test_retrying_store_counts_each_put_attempt() {
        // given:
        let (recorder, helper) = test_recorder_helper();
        let flaky = Arc::new(FlakyObjectStore::new(Arc::new(InMemory::new()), 2));
        let instrumented = Arc::new(InstrumentedObjectStore::new(
            flaky.clone(),
            &helper,
            ObjectStoreComponent::Db,
            ObjectStoreType::Main,
        ));
        let retrying = RetryingObjectStore::new(
            instrumented,
            Arc::new(DbRand::default()),
            Arc::new(DefaultSystemClock::default()),
            None,
        );

        // when:
        retrying
            .put(&Path::from("a"), "hello".into())
            .await
            .unwrap();

        // then:
        assert_eq!(flaky.put_attempts(), 3);
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                REQUEST_COUNT,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "put",
                    "put"
                )
            ),
            Some(3)
        );
    }

    #[tokio::test]
    async fn test_put_multipart_records_each_api_call() {
        // given:
        let (recorder, helper) = test_recorder_helper();
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store = InstrumentedObjectStore::new(
            inner,
            &helper,
            ObjectStoreComponent::Db,
            ObjectStoreType::Main,
        );
        let path = Path::from("multipart");

        // when:
        let mut upload = store.put_multipart(&path).await.unwrap();
        upload.put_part("hello".into()).await.unwrap();
        upload.complete().await.unwrap();

        // then:
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                REQUEST_COUNT,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "put",
                    "multipart_init"
                ),
            ),
            Some(1)
        );
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                REQUEST_COUNT,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "put",
                    "multipart_part"
                ),
            ),
            Some(1)
        );
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                REQUEST_COUNT,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "put",
                    "multipart_complete"
                ),
            ),
            Some(1)
        );
    }

    #[test]
    fn test_distinguishes_series_by_component_and_store_type() {
        // given:
        let (recorder, helper) = test_recorder_helper();
        let db_main = crate::instrumented_object_store::stats::ObjectStoreStats::new(
            &helper,
            ObjectStoreComponent::Db,
            ObjectStoreType::Main,
        );
        let gc_wal = crate::instrumented_object_store::stats::ObjectStoreStats::new(
            &helper,
            ObjectStoreComponent::Gc,
            ObjectStoreType::Wal,
        );

        // when:
        db_main.put.record(Duration::from_millis(1), true);
        gc_wal.put.record(Duration::from_millis(1), false);

        // then:
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                REQUEST_COUNT,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "put",
                    "put"
                )
            ),
            Some(1)
        );
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                ERROR_COUNT,
                &get_labels(
                    ObjectStoreComponent::Db,
                    ObjectStoreType::Main,
                    "put",
                    "put"
                )
            ),
            Some(0)
        );
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                REQUEST_COUNT,
                &get_labels(ObjectStoreComponent::Gc, ObjectStoreType::Wal, "put", "put")
            ),
            Some(1)
        );
        assert_eq!(
            lookup_metric_with_labels(
                &recorder,
                ERROR_COUNT,
                &get_labels(ObjectStoreComponent::Gc, ObjectStoreType::Wal, "put", "put")
            ),
            Some(1)
        );
    }
}
