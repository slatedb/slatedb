use crate::TransactionalObjectError::CallbackError;
use crate::{
    BoundaryObject, MonotonicId, ObjectCodec, SequencedStorageProtocol, TransactionalObjectError,
};
use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use log::{debug, error, warn};
use object_store::path::Path;
use object_store::Error::{AlreadyExists, Precondition};
use object_store::{
    Error, GetOptions, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion,
};
use parking_lot::Mutex;
use slatedb_common::expected_not_found::ExpectedNotFound;
use slatedb_common::object_metadata::IdentifiedObjectMetadata;
use std::collections::Bound;
use std::collections::Bound::Unbounded;
use std::ops::RangeBounds;
use std::sync::Arc;

const MAX_PROBES: usize = 4;

/// Implements `SequencedStorageProtocol<T>` on object storage.
///
/// ## File layout and naming
/// - Objects are stored under a root directory and logical subdirectory provided at
///   construction time (see `ObjectStoreSequencedStorageProtocol::new`).
/// - Each version is a single file whose name is a zero-padded 20-digit decimal id
///   followed by a fixed suffix, e.g. `00000000000000000001.manifest`.
/// - New versions must use the next consecutive id (`current_id + 1`).
/// - We rely on `put_if_not_exists` to enforce CAS at the storage layer. If a file with
///   the same id already exists, the write fails with `ObjectVersionExists`.
pub struct ObjectStoreSequencedStorageProtocol<T> {
    object_store: Arc<dyn ObjectStore>,
    dir_path: Path,
    codec: Box<dyn ObjectCodec<T>>,
    file_suffix: &'static str,
    boundary: Arc<dyn BoundaryObject>,
    latest: Mutex<Option<(MonotonicId, Bytes)>>,
}

impl<T> ObjectStoreSequencedStorageProtocol<T> {
    pub fn new(
        root_path: &Path,
        object_store: Arc<dyn ObjectStore>,
        subdir: &str,
        file_suffix: &'static str,
        codec: Box<dyn ObjectCodec<T>>,
    ) -> Self {
        let boundary = Arc::new(ObjectStoreBoundaryObject::new(
            root_path,
            object_store.clone(),
            subdir,
        ));
        Self::new_with_boundary(
            root_path,
            object_store,
            subdir,
            file_suffix,
            codec,
            boundary,
        )
    }

    pub fn new_with_boundary(
        root_path: &Path,
        object_store: Arc<dyn ObjectStore>,
        subdir: &str,
        file_suffix: &'static str,
        codec: Box<dyn ObjectCodec<T>>,
        boundary: Arc<dyn BoundaryObject>,
    ) -> Self {
        Self {
            object_store,
            dir_path: root_path.clone().join(subdir),
            codec,
            file_suffix,
            boundary,
            latest: Mutex::new(None),
        }
    }

    fn path_for(&self, id: MonotonicId) -> Path {
        self.dir_path
            .clone()
            .join(format!("{:020}.{}", id.id(), self.file_suffix))
    }

    fn parse_id(&self, path: &Path) -> Result<MonotonicId, TransactionalObjectError> {
        match path.extension() {
            Some(ext) if ext == self.file_suffix => path
                .filename()
                .expect("invalid filename")
                .split('.')
                .next()
                .ok_or_else(|| TransactionalObjectError::InvalidObjectState)?
                .parse()
                .map(MonotonicId::new)
                .map_err(|_| TransactionalObjectError::InvalidObjectState),
            _ => Err(TransactionalObjectError::InvalidObjectState),
        }
    }

    fn maybe_cache_latest(&self, id: MonotonicId, bytes: Bytes) {
        let mut latest = self.latest.lock();
        if latest
            .as_ref()
            .map(|(cached_id, _)| id > *cached_id)
            .unwrap_or(true)
        {
            *latest = Some((id, bytes));
        }
    }

    fn invalidate_cached(&self, id: MonotonicId) {
        let mut latest = self.latest.lock();
        if matches!(latest.as_ref(), Some((cached_id, _)) if *cached_id == id) {
            *latest = None;
        }
    }

    fn invalidate_cached_through(&self, boundary: MonotonicId) {
        let mut latest = self.latest.lock();
        if matches!(latest.as_ref(), Some((cached_id, _)) if *cached_id <= boundary) {
            *latest = None;
        }
    }

    async fn try_read_bytes_unchecked(
        &self,
        id: MonotonicId,
        options: GetOptions,
    ) -> Result<Option<Bytes>, TransactionalObjectError> {
        let path = self.path_for(id);
        match self.object_store.get_opts(&path, options).await {
            Ok(obj) => obj
                .bytes()
                .await
                .map(Some)
                .map_err(TransactionalObjectError::from),
            Err(Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(TransactionalObjectError::from(e)),
        }
    }
}

/// Implements [`BoundaryObject`] on object storage.
///
/// The boundary is stored as a single ASCII-encoded `u64` at
/// `<root_path>/gc/<name>.boundary`. A missing boundary file is treated as `0`
/// even if this process already has a cached boundary observation.
///
/// Successful reads cache the boundary value along with object-store version
/// metadata. Later reads pass the cached ETag as `if-none-match`, allowing stores
/// that support conditional GETs to return `NotModified`; in that case the cached
/// boundary is reused without fetching the object body again.
pub struct ObjectStoreBoundaryObject {
    object_store: Arc<dyn ObjectStore>,
    filepath: Path,
    /// Caches the last observed boundary and object-store version metadata for
    /// conditional reads.
    cache: Mutex<Option<(MonotonicId, UpdateVersion)>>,
}

impl ObjectStoreBoundaryObject {
    pub fn new(root_path: &Path, object_store: Arc<dyn ObjectStore>, name: &str) -> Self {
        Self {
            object_store,
            filepath: root_path
                .clone()
                .join("gc")
                .join(format!("{name}.boundary")),
            cache: Mutex::new(None),
        }
    }

    /// Updates the cached boundary and version metadata without moving the cached
    /// boundary backward.
    ///
    /// ## Arguments
    ///
    /// * `boundary` - The boundary value read from or written to object storage.
    /// * `version` - The object-store version metadata associated with `boundary`.
    ///
    /// ## Returns
    ///
    /// The boundary and optional version metadata that callers should use after
    /// applying the cache's monotonicity rule.
    fn update_cache(
        &self,
        boundary: MonotonicId,
        version: UpdateVersion,
    ) -> (MonotonicId, Option<UpdateVersion>) {
        let mut cache = self.cache.lock();
        if let Some((cached_id, cached_version)) = cache.as_ref() {
            if *cached_id > boundary {
                return (*cached_id, Some(cached_version.clone()));
            }
        }

        *cache = Some((boundary, version.clone()));
        (boundary, Some(version))
    }

    /// Reads the durable boundary, using a conditional GET when cached version
    /// metadata is present.
    async fn read_boundary(
        &self,
    ) -> Result<(MonotonicId, Option<UpdateVersion>), TransactionalObjectError> {
        let cached = self.cache.lock().clone();
        let mut opts = GetOptions {
            if_none_match: cached
                .as_ref()
                .and_then(|(_, version)| version.e_tag.clone()),
            ..GetOptions::default()
        };
        // A boundary that this process never observed may not exist yet.
        if cached.is_none() {
            opts.extensions = ExpectedNotFound.into();
        }

        match self.object_store.get_opts(&self.filepath, opts).await {
            Ok(result) => {
                let version = UpdateVersion {
                    e_tag: result.meta.e_tag.clone(),
                    version: result.meta.version.clone(),
                };
                let bytes = result.bytes().await?;
                let boundary = MonotonicId::new(
                    std::str::from_utf8(&bytes)
                        .map_err(|_| TransactionalObjectError::InvalidObjectState)?
                        .trim()
                        .parse()
                        .map_err(|_| TransactionalObjectError::InvalidObjectState)?,
                );
                Ok(self.update_cache(boundary, version))
            }
            Err(Error::NotModified { .. }) => match self.cache.lock().clone() {
                Some((boundary, version)) => Ok((boundary, Some(version))),
                // NotModified implies we have a cache, since we need the
                // version's ETag for the conditional GET. If cache is missing,
                // treat as invalid state.
                None => {
                    error!(
                        "received NotModified without cache [path={}]",
                        self.filepath
                    );
                    Err(TransactionalObjectError::InvalidObjectState)
                }
            },
            // The cache snapshot was taken before the GET. The cache is only set after a
            // successful GET or put, so the boundary existed before this GET was sent. With
            // a strongly consistent store, NotFound now means something outside SlateDB
            // removed it. Fail instead of resetting the boundary to zero, which would stop
            // fencing stale writes.
            Err(Error::NotFound { .. }) if cached.is_some() => {
                error!(
                    "boundary object removed after it was observed [path={}]",
                    self.filepath
                );
                Err(TransactionalObjectError::InvalidObjectState)
            }
            // A missing boundary that this process never observed is treated as zero. Don't
            // use a cache that was set after the GET was sent, because a write that occurred
            // before a boundary file exists is valid even if we later have a cached boundary
            // above it. This arm cannot tell "never created" from "removed before this
            // process observed it". In the second case, it returns zero and fencing is lost.
            Err(Error::NotFound { .. }) => Ok((MonotonicId::new(0), None)),
            Err(e) => Err(TransactionalObjectError::from(e)),
        }
    }

    /// Checks that the given id is above the boundary, returning an error if not.
    ///
    /// ## Arguments
    /// - `id` - The id to check against the boundary.
    /// - `boundary` - The boundary to check against.
    ///
    /// ## Returns
    /// - `Ok(())` if the id is above the boundary.
    /// - `Err(TransactionalObjectError::ObjectVersionExists)` if the id is at or
    ///   below the boundary.
    async fn check_boundary(
        &self,
        id: MonotonicId,
        boundary: MonotonicId,
    ) -> Result<(), TransactionalObjectError> {
        if id <= boundary {
            debug!(
                "object version is behind boundary: id={:?}, boundary={:?}",
                id.id(),
                boundary.id()
            );
            return Err(TransactionalObjectError::ObjectVersionExists);
        }
        Ok(())
    }
}

#[async_trait]
impl BoundaryObject for ObjectStoreBoundaryObject {
    async fn check(&self, id: MonotonicId) -> Result<(), TransactionalObjectError> {
        // Check the cache first to avoid an object store call when the boundary is stable.
        let cached_boundary = self.cache.lock().clone();
        if let Some((boundary, _)) = cached_boundary {
            self.check_boundary(id, boundary).await?;
        }
        // If cache passed, double check against object store using GET If-None-Match.
        let (boundary, _) = self.read_boundary().await?;
        self.check_boundary(id, boundary).await
    }

    async fn advance(&self, boundary: MonotonicId) -> Result<(), TransactionalObjectError> {
        loop {
            // Use the cache if it's available. If it's stale, we'll refresh the cache when
            // we check the `put_result`.
            let cached_boundary = self.cache.lock().clone();
            let (current_boundary, current_version) =
                if let Some((boundary, version)) = cached_boundary {
                    (boundary, Some(version))
                } else {
                    // No cache, so we have to go to the object store.
                    self.read_boundary().await?
                };

            if current_boundary >= boundary {
                return Ok(());
            }

            let put_result = match current_version {
                Some(version) => {
                    self.object_store
                        .put_opts(
                            &self.filepath,
                            PutPayload::from(boundary.id().to_string()),
                            PutOptions::from(PutMode::Update(version)),
                        )
                        .await
                }
                None => {
                    self.object_store
                        .put_opts(
                            &self.filepath,
                            PutPayload::from(boundary.id().to_string()),
                            PutOptions::from(PutMode::Create),
                        )
                        .await
                }
            };

            match put_result {
                Ok(result) => {
                    self.update_cache(boundary, result.into());
                    return Ok(());
                }
                // Try again if the boundary was concurrently updated by another process.
                Err(AlreadyExists { .. } | Precondition { .. }) => {
                    // Refresh the cache so re-attempts always use the fresh boundary.
                    self.read_boundary().await?;
                }
                Err(e) => return Err(TransactionalObjectError::from(e)),
            }
        }
    }
}

#[async_trait]
impl<T: Send + Sync> BoundaryObject for ObjectStoreSequencedStorageProtocol<T> {
    async fn check(&self, id: MonotonicId) -> Result<(), TransactionalObjectError> {
        let result = self.boundary.check(id).await;
        if matches!(&result, Err(TransactionalObjectError::ObjectVersionExists)) {
            self.invalidate_cached(id);
        }
        result
    }

    async fn advance(&self, boundary: MonotonicId) -> Result<(), TransactionalObjectError> {
        self.boundary.advance(boundary).await?;
        self.invalidate_cached_through(boundary);
        Ok(())
    }
}

#[async_trait]
impl<T: Send + Sync> SequencedStorageProtocol<T> for ObjectStoreSequencedStorageProtocol<T> {
    async fn write_unchecked(
        &self,
        current_id: Option<MonotonicId>,
        new_value: &T,
    ) -> Result<MonotonicId, TransactionalObjectError> {
        let id = current_id
            .map(|id| id.next())
            .unwrap_or(MonotonicId::initial());
        let path = self.path_for(id);
        let bytes = self.codec.encode(new_value);
        self.object_store
            .put_opts(
                &path,
                PutPayload::from_bytes(bytes.clone()),
                PutOptions::from(PutMode::Create),
            )
            .await
            .map_err(|err| {
                if let AlreadyExists { path: _, source: _ } = err {
                    TransactionalObjectError::ObjectVersionExists
                } else {
                    TransactionalObjectError::from(err)
                }
            })?;
        self.maybe_cache_latest(id, bytes);
        Ok(id)
    }

    async fn try_read_latest_unchecked(
        &self,
    ) -> Result<Option<(MonotonicId, T)>, TransactionalObjectError> {
        let cached = self.latest.lock().clone();
        if let Some((mut id, mut bytes)) = cached {
            for _ in 0..MAX_PROBES {
                let next_id = id.next();
                let options = GetOptions {
                    extensions: ExpectedNotFound.into(),
                    ..GetOptions::default()
                };
                match self.try_read_bytes_unchecked(next_id, options).await? {
                    Some(next_bytes) => {
                        id = next_id;
                        bytes = next_bytes;
                        self.maybe_cache_latest(id, bytes.clone());
                    }
                    // IDs are consecutive, so a missing successor means the
                    // cached object is the latest version.
                    None => {
                        return self
                            .codec
                            .decode(&bytes)
                            .map(|value| Some((id, value)))
                            .map_err(CallbackError);
                    }
                }
            }
            debug!(
                "latest read probe limit reached, falling back to list [directory={}, last_seen_id={}, probes={}]",
                self.dir_path,
                id.id(),
                MAX_PROBES,
            );
        }

        loop {
            let files = self.list(Unbounded, Unbounded).await?;
            let cached = self.latest.lock().clone();
            if let Some(file) = files.last() {
                // Reuse cached bytes when LIST selects the cached ID instead of issuing another GET.
                let bytes = match cached {
                    Some((cached_id, bytes)) if cached_id == file.id => Some(bytes),
                    _ => {
                        self.try_read_bytes_unchecked(file.id, GetOptions::default())
                            .await?
                    }
                };
                match bytes {
                    // File listed but not found. Probably deleted by GC. Retry list/read.
                    // See https://github.com/slatedb/slatedb/issues/1215 for more details.
                    None => {
                        warn!(
                            "listed file missing on read, retrying [location={}]",
                            file.metadata.location,
                        );
                    }
                    Some(bytes) => {
                        let value = self.codec.decode(&bytes).map_err(CallbackError)?;
                        self.maybe_cache_latest(file.id, bytes);
                        return Ok(Some((file.id, value)));
                    }
                }
            } else {
                // Clear the observed entry so a later read cannot resurrect it after an empty LIST.
                if let Some((cached_id, _)) = cached {
                    self.invalidate_cached(cached_id);
                }
                break;
            }
        }
        Ok(None)
    }

    async fn try_read_unchecked(
        &self,
        id: MonotonicId,
    ) -> Result<Option<T>, TransactionalObjectError> {
        match self
            .try_read_bytes_unchecked(id, GetOptions::default())
            .await?
        {
            Some(bytes) => self.codec.decode(&bytes).map(Some).map_err(CallbackError),
            None => Ok(None),
        }
    }

    // List files for this object type within an id range
    async fn list(
        &self,
        from: Bound<MonotonicId>,
        to: Bound<MonotonicId>,
    ) -> Result<Vec<IdentifiedObjectMetadata<MonotonicId>>, TransactionalObjectError> {
        let mut files_stream = self.object_store.list(Some(&self.dir_path));
        let mut items = Vec::new();
        let id_range = (from, to);
        while let Some(file) = match files_stream.next().await.transpose() {
            Ok(file) => file,
            Err(e) => return Err(TransactionalObjectError::from(e)),
        } {
            match self.parse_id(&file.location) {
                Ok(id) if id_range.contains(&id) => {
                    items.push(IdentifiedObjectMetadata::from_object_meta(id, file));
                }
                Err(e) => warn!(
                    "unknown file in directory [base={}, location={}, object_store={}, error={:?}]",
                    self.dir_path, file.location, self.object_store, e,
                ),
                _ => {}
            }
        }
        items.sort_by_key(|m| m.id);
        Ok(items)
    }

    // Delete a specific versioned file (no additional validation)
    async fn delete_unchecked(&self, id: MonotonicId) -> Result<(), TransactionalObjectError> {
        let path = self.path_for(id);
        debug!("deleting object [record_path={}]", path);
        self.object_store
            .delete(&path)
            .await
            .map_err(TransactionalObjectError::from)?;
        self.invalidate_cached(id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{ObjectStoreBoundaryObject, ObjectStoreSequencedStorageProtocol};
    use crate::tests::{new_store, TestVal, TestValCodec};
    use crate::{
        BoundaryObject, MonotonicId, ObjectCodec, SequencedStorageProtocol,
        SimpleTransactionalObject, TransactionalObject, TransactionalObjectError,
        TransactionalStorageProtocol,
    };
    use chrono::Utc;
    use futures::stream::{self, BoxStream};
    use futures::StreamExt;
    use object_store::local::LocalFileSystem;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, Error as ObjectStoreError, GetOptions, GetResult, ListResult, MultipartUpload,
        ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
        PutResult, Result as ObjectStoreResult, UpdateVersion,
    };
    use slatedb_common::expected_not_found::ExpectedNotFound;
    use std::collections::Bound::{Excluded, Included, Unbounded};
    use std::fmt;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex as StdMutex};
    use tokio::sync::Notify;

    /// A flaky object store that simulates a missing file on the first list() call.
    /// On the first call to list(), it returns a file with `missing_id`. On subsequent
    /// calls, it returns a file with `present_id`. This allows testing retry logic in
    /// `try_read_latest` when a listed file is missing on read. This can happen if the
    /// garbage collector deletes a file between the list and get calls.
    #[derive(Debug)]
    struct FlakyListStore {
        inner: InMemory,
        list_calls: AtomicUsize,
        missing_id: u64,
        present_id: u64,
        file_suffix: &'static str,
    }

    impl FlakyListStore {
        fn new(
            inner: InMemory,
            missing_id: u64,
            present_id: u64,
            file_suffix: &'static str,
        ) -> Self {
            Self {
                inner,
                list_calls: AtomicUsize::new(0),
                missing_id,
                present_id,
                file_suffix,
            }
        }

        fn path_for(&self, id: u64) -> Path {
            Path::from(format!("{:020}.{}", id, self.file_suffix))
        }
    }

    impl fmt::Display for FlakyListStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "FlakyListStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FlakyListStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjectStoreResult<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> ObjectStoreResult<GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, ObjectStoreResult<Path>>,
        ) -> BoxStream<'static, ObjectStoreResult<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            _prefix: Option<&Path>,
        ) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            let call = self.list_calls.fetch_add(1, Ordering::SeqCst);
            let id = if call == 0 {
                self.missing_id
            } else {
                self.present_id
            };
            let meta = ObjectMeta {
                location: self.path_for(id),
                last_modified: Utc::now(),
                size: 0,
                e_tag: None,
                version: None,
            };
            stream::iter(vec![Ok(meta)]).boxed()
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> ObjectStoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> ObjectStoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[derive(Debug)]
    struct BlockingNotFoundGet {
        started: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[derive(Debug)]
    struct CountingGetStore {
        inner: InMemory,
        get_opts_calls: AtomicUsize,
        if_none_match_gets: AtomicUsize,
        expected_not_found_gets: AtomicUsize,
        list_calls: AtomicUsize,
        list_empty: AtomicBool,
        blocking_not_found: StdMutex<Option<BlockingNotFoundGet>>,
    }

    impl CountingGetStore {
        fn new() -> Self {
            Self {
                inner: InMemory::new(),
                get_opts_calls: AtomicUsize::new(0),
                if_none_match_gets: AtomicUsize::new(0),
                expected_not_found_gets: AtomicUsize::new(0),
                list_calls: AtomicUsize::new(0),
                list_empty: AtomicBool::new(false),
                blocking_not_found: StdMutex::new(None),
            }
        }

        fn block_next_get_opts_with_not_found(&self) -> (Arc<Notify>, Arc<Notify>) {
            let started = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            *self.blocking_not_found.lock().unwrap() = Some(BlockingNotFoundGet {
                started: started.clone(),
                release: release.clone(),
            });
            (started, release)
        }
    }

    impl fmt::Display for CountingGetStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "CountingGetStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingGetStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjectStoreResult<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> ObjectStoreResult<GetResult> {
            self.get_opts_calls.fetch_add(1, Ordering::SeqCst);
            if options.if_none_match.is_some() {
                self.if_none_match_gets.fetch_add(1, Ordering::SeqCst);
            }
            if options.extensions.get::<ExpectedNotFound>().is_some() {
                self.expected_not_found_gets.fetch_add(1, Ordering::SeqCst);
            }
            let blocking = self.blocking_not_found.lock().unwrap().take();
            if let Some(blocking) = blocking {
                blocking.started.notify_one();
                blocking.release.notified().await;
                return Err(ObjectStoreError::NotFound {
                    path: location.to_string(),
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        "injected missing boundary",
                    )),
                });
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, ObjectStoreResult<Path>>,
        ) -> BoxStream<'static, ObjectStoreResult<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            self.list_calls.fetch_add(1, Ordering::SeqCst);
            if self.list_empty.load(Ordering::SeqCst) {
                return stream::empty().boxed();
            }
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> ObjectStoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> ObjectStoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn new_counting_protocol() -> (
        Arc<CountingGetStore>,
        Arc<ObjectStoreSequencedStorageProtocol<TestVal>>,
    ) {
        let counting_store = Arc::new(CountingGetStore::new());
        let object_store: Arc<dyn ObjectStore> = counting_store.clone();
        let protocol = Arc::new(ObjectStoreSequencedStorageProtocol::new(
            &Path::from("/root"),
            object_store,
            "test",
            "val",
            Box::new(TestValCodec),
        ));
        (counting_store, protocol)
    }

    async fn put_test_value(store: &CountingGetStore, id: u64, value: &TestVal) {
        let path = Path::from(format!("/root/test/{:020}.val", id));
        store
            .put(&path, PutPayload::from_bytes(TestValCodec.encode(value)))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_boundary_check_allows_missing_boundary() {
        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let boundary =
            ObjectStoreBoundaryObject::new(&Path::from("/root"), object_store, "manifest");

        boundary.check(MonotonicId::new(1)).await.unwrap();
    }

    #[tokio::test]
    async fn test_boundary_check_supports_local_filesystem_conditional_get() {
        let tempdir = tempfile::tempdir().unwrap();
        let object_store: Arc<dyn ObjectStore> = Arc::new(
            LocalFileSystem::new_with_prefix(tempdir.path()).expect("create local object store"),
        );
        let root = Path::from("root");
        let boundary_path = root.clone().join("gc").join("manifest.boundary");
        object_store
            .put(&boundary_path, PutPayload::from("2"))
            .await
            .unwrap();
        let boundary = ObjectStoreBoundaryObject::new(&root, object_store.clone(), "manifest");

        // The first check reads and caches the boundary and its filesystem ETag.
        boundary.check(MonotonicId::new(3)).await.unwrap();
        assert!(boundary
            .cache
            .lock()
            .as_ref()
            .and_then(|(_, version)| version.e_tag.as_ref())
            .is_some());

        // The second check sends GET If-None-Match. LocalFileSystem returns NotModified,
        // which the boundary implementation must handle by reusing its cache.
        boundary.check(MonotonicId::new(3)).await.unwrap();

        // Replace the file directly rather than calling BoundaryObject::advance, since
        // LocalFileSystem does not support PutMode::Update. Use a differently sized value
        // so filesystems with coarse mtime resolution still produce a different ETag.
        object_store
            .put(&boundary_path, PutPayload::from("40"))
            .await
            .unwrap();
        let err = boundary.check(MonotonicId::new(3)).await.unwrap_err();
        assert!(matches!(err, TransactionalObjectError::ObjectVersionExists));
        boundary.check(MonotonicId::new(41)).await.unwrap();
    }

    #[tokio::test]
    async fn test_boundary_advance_creates_boundary_and_rejects_at_or_below_it() {
        let object_store = Arc::new(InMemory::new());
        let boundary =
            ObjectStoreBoundaryObject::new(&Path::from("/root"), object_store.clone(), "manifest");

        boundary.advance(MonotonicId::new(2)).await.unwrap();

        let err = boundary.check(MonotonicId::new(2)).await.unwrap_err();
        assert!(matches!(err, TransactionalObjectError::ObjectVersionExists));
        boundary.check(MonotonicId::new(3)).await.unwrap();

        let raw_boundary = object_store
            .get(&Path::from("/root/gc/manifest.boundary"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!("2", std::str::from_utf8(&raw_boundary).unwrap());
    }

    #[tokio::test]
    async fn test_boundary_advance_is_monotonic() {
        let object_store = Arc::new(InMemory::new());
        let boundary =
            ObjectStoreBoundaryObject::new(&Path::from("/root"), object_store.clone(), "manifest");

        boundary.advance(MonotonicId::new(3)).await.unwrap();
        boundary.advance(MonotonicId::new(2)).await.unwrap();

        let err = boundary.check(MonotonicId::new(3)).await.unwrap_err();
        assert!(matches!(err, TransactionalObjectError::ObjectVersionExists));

        let raw_boundary = object_store
            .get(&Path::from("/root/gc/manifest.boundary"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!("3", std::str::from_utf8(&raw_boundary).unwrap());
    }

    #[tokio::test]
    async fn test_boundary_check_reuses_cache_on_not_modified() {
        let counting_store = Arc::new(CountingGetStore::new());
        let object_store: Arc<dyn ObjectStore> = counting_store.clone();
        let boundary =
            ObjectStoreBoundaryObject::new(&Path::from("/root"), object_store.clone(), "manifest");

        boundary.advance(MonotonicId::new(2)).await.unwrap();

        let if_none_match_gets = counting_store.if_none_match_gets.load(Ordering::SeqCst);
        boundary.check(MonotonicId::new(3)).await.unwrap();

        assert_eq!(
            if_none_match_gets + 1,
            counting_store.if_none_match_gets.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn test_boundary_check_rejects_from_cache_without_get() {
        let counting_store = Arc::new(CountingGetStore::new());
        let object_store: Arc<dyn ObjectStore> = counting_store.clone();
        let boundary =
            ObjectStoreBoundaryObject::new(&Path::from("/root"), object_store.clone(), "manifest");

        boundary.advance(MonotonicId::new(2)).await.unwrap();

        let get_opts_calls = counting_store.get_opts_calls.load(Ordering::SeqCst);
        let err = boundary.check(MonotonicId::new(2)).await.unwrap_err();

        assert!(matches!(err, TransactionalObjectError::ObjectVersionExists));
        assert_eq!(
            get_opts_calls,
            counting_store.get_opts_calls.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn test_boundary_check_refreshes_cache_when_etag_changes() {
        let counting_store = Arc::new(CountingGetStore::new());
        let object_store: Arc<dyn ObjectStore> = counting_store.clone();
        let first_boundary =
            ObjectStoreBoundaryObject::new(&Path::from("/root"), object_store.clone(), "manifest");
        let second_boundary =
            ObjectStoreBoundaryObject::new(&Path::from("/root"), object_store, "manifest");

        first_boundary.advance(MonotonicId::new(2)).await.unwrap();
        second_boundary.advance(MonotonicId::new(4)).await.unwrap();

        let err = first_boundary.check(MonotonicId::new(4)).await.unwrap_err();

        assert!(matches!(err, TransactionalObjectError::ObjectVersionExists));
    }

    #[tokio::test]
    async fn test_boundary_advance_retries_after_conflicting_boundary_update() {
        let object_store = Arc::new(InMemory::new());
        let first_boundary =
            ObjectStoreBoundaryObject::new(&Path::from("/root"), object_store.clone(), "manifest");
        let second_boundary =
            ObjectStoreBoundaryObject::new(&Path::from("/root"), object_store.clone(), "manifest");

        first_boundary.advance(MonotonicId::new(2)).await.unwrap();
        second_boundary.advance(MonotonicId::new(3)).await.unwrap();

        first_boundary.advance(MonotonicId::new(4)).await.unwrap();

        let raw_boundary = object_store
            .get(&Path::from("/root/gc/manifest.boundary"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!("4", std::str::from_utf8(&raw_boundary).unwrap());
    }

    #[tokio::test]
    async fn test_boundary_read_returns_zero_when_not_found_get_has_cached_boundary() {
        let counting_store = Arc::new(CountingGetStore::new());
        let (started, release) = counting_store.block_next_get_opts_with_not_found();
        let object_store: Arc<dyn ObjectStore> = counting_store;
        let boundary = Arc::new(ObjectStoreBoundaryObject::new(
            &Path::from("/root"),
            object_store,
            "manifest",
        ));

        let read = tokio::spawn({
            let boundary = boundary.clone();
            async move { boundary.read_boundary().await }
        });

        started.notified().await;
        *boundary.cache.lock() = Some((
            MonotonicId::new(2),
            UpdateVersion {
                e_tag: Some("\"etag\"".to_string()),
                version: None,
            },
        ));
        release.notify_one();

        let (observed_boundary, observed_version) = read.await.unwrap().unwrap();
        assert_eq!(MonotonicId::new(0), observed_boundary);
        assert!(observed_version.is_none());
    }

    #[tokio::test]
    async fn test_boundary_advance_fails_when_observed_boundary_is_removed() {
        // InMemory returns Precondition for PutMode::Update on a missing object.
        // S3 behaves the same way through object_store. Before the fix, advance
        // retried the same update forever.
        let object_store = Arc::new(InMemory::new());
        let boundary =
            ObjectStoreBoundaryObject::new(&Path::from("/root"), object_store.clone(), "manifest");
        let boundary_path = Path::from("/root/gc/manifest.boundary");

        boundary.advance(MonotonicId::new(2)).await.unwrap();
        object_store.delete(&boundary_path).await.unwrap();

        let err = boundary.advance(MonotonicId::new(4)).await.unwrap_err();
        assert!(matches!(err, TransactionalObjectError::InvalidObjectState));

        // The removed boundary must not be recreated with a reset value.
        let err = object_store.get(&boundary_path).await.unwrap_err();
        assert!(matches!(err, ObjectStoreError::NotFound { .. }));
    }

    #[tokio::test]
    async fn test_boundary_check_fails_when_observed_boundary_is_removed() {
        let object_store = Arc::new(InMemory::new());
        let boundary =
            ObjectStoreBoundaryObject::new(&Path::from("/root"), object_store.clone(), "manifest");

        boundary.advance(MonotonicId::new(2)).await.unwrap();
        object_store
            .delete(&Path::from("/root/gc/manifest.boundary"))
            .await
            .unwrap();

        // An id above the cached boundary passes the cache check, so check reads the
        // store and finds the boundary gone.
        let err = boundary.check(MonotonicId::new(3)).await.unwrap_err();
        assert!(matches!(err, TransactionalObjectError::InvalidObjectState));
    }

    #[tokio::test]
    async fn test_boundary_read_expects_not_found_only_without_cache() {
        let counting_store = Arc::new(CountingGetStore::new());
        let object_store: Arc<dyn ObjectStore> = counting_store.clone();
        let boundary =
            ObjectStoreBoundaryObject::new(&Path::from("/root"), object_store, "manifest");

        boundary.check(MonotonicId::new(1)).await.unwrap();
        assert_eq!(
            1,
            counting_store
                .expected_not_found_gets
                .load(Ordering::SeqCst),
            "without a cache, the boundary may not exist yet"
        );

        boundary.advance(MonotonicId::new(2)).await.unwrap();
        let expected_not_found_gets = counting_store
            .expected_not_found_gets
            .load(Ordering::SeqCst);
        boundary.check(MonotonicId::new(3)).await.unwrap();
        assert_eq!(
            expected_not_found_gets,
            counting_store
                .expected_not_found_gets
                .load(Ordering::SeqCst),
            "with a cache, the boundary must still exist"
        );
    }

    #[tokio::test]
    async fn test_list_ranges_sorted() {
        let store = new_store();
        let mut sr = SimpleTransactionalObject::<TestVal>::init(
            Arc::clone(&store) as Arc<dyn TransactionalStorageProtocol<TestVal, MonotonicId>>,
            TestVal {
                epoch: 0,
                payload: 1,
            },
        )
        .await
        .unwrap();
        for p in 2..=4u64 {
            let mut dirty = sr.prepare_dirty().unwrap();
            dirty.value = TestVal {
                epoch: 0,
                payload: p,
            };
            sr.update(dirty).await.unwrap();
        }

        let all = store.list(Unbounded, Unbounded).await.unwrap();
        assert_eq!(4, all.len());
        assert!(all.windows(2).all(|w| w[0].id < w[1].id));
        assert_eq!(
            Path::from("/root/test/00000000000000000001.val"),
            all[0].metadata.location
        );
        assert_eq!(
            Path::from("/root/test/00000000000000000004.val"),
            all[3].metadata.location
        );

        let right_bounded = store.list(Unbounded, Excluded(3.into())).await.unwrap();
        assert_eq!(2, right_bounded.len());
        assert_eq!(1, right_bounded[0].id);
        assert_eq!(2, right_bounded[1].id);

        let left_bounded = store.list(Included(3.into()), Unbounded).await.unwrap();
        assert_eq!(2, left_bounded.len());
        assert_eq!(3, left_bounded[0].id);
        assert_eq!(4, left_bounded[1].id);
    }

    #[tokio::test]
    async fn test_try_read_unchecked_missing_returns_none() {
        let store = new_store();

        let missing = store.try_read_unchecked(1.into()).await.unwrap();

        assert!(missing.is_none());
    }

    #[tokio::test]
    async fn test_try_read_unchecked_does_not_expect_not_found() {
        let (object_store, store) = new_counting_protocol();

        let missing = store.try_read_unchecked(1.into()).await.unwrap();

        assert!(missing.is_none());
        assert_eq!(
            0,
            object_store.expected_not_found_gets.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn test_latest_read_expects_not_found_only_on_probe() {
        let (object_store, store) = new_counting_protocol();
        let value = TestVal {
            epoch: 1,
            payload: 10,
        };
        put_test_value(&object_store, 1, &value).await;

        store.try_read_latest_unchecked().await.unwrap().unwrap();
        assert_eq!(
            0,
            object_store.expected_not_found_gets.load(Ordering::SeqCst),
            "the cold read reads the listed id 1, which must exist"
        );

        store.try_read_latest_unchecked().await.unwrap().unwrap();
        assert_eq!(
            1,
            object_store.expected_not_found_gets.load(Ordering::SeqCst),
            "the warm read probes id 2, which may not exist yet"
        );
    }

    #[tokio::test]
    async fn test_latest_read_caches_bytes_after_list() {
        let (object_store, store) = new_counting_protocol();
        let expected = TestVal {
            epoch: 1,
            payload: 10,
        };
        put_test_value(&object_store, 1, &expected).await;

        let first = store.try_read_latest_unchecked().await.unwrap().unwrap();
        assert_eq!((MonotonicId::new(1), expected.clone()), first);
        assert_eq!(1, object_store.list_calls.load(Ordering::SeqCst));

        let gets = object_store.get_opts_calls.load(Ordering::SeqCst);
        let second = store.try_read_latest_unchecked().await.unwrap().unwrap();
        assert_eq!((MonotonicId::new(1), expected), second);
        assert_eq!(1, object_store.list_calls.load(Ordering::SeqCst));
        assert_eq!(
            gets + 1,
            object_store.get_opts_calls.load(Ordering::SeqCst),
            "the warm read should only probe id 2"
        );
    }

    #[tokio::test]
    async fn test_latest_read_linearly_probes_from_cached_id() {
        let (object_store, store) = new_counting_protocol();
        let first = TestVal {
            epoch: 1,
            payload: 10,
        };
        let second = TestVal {
            epoch: 1,
            payload: 20,
        };
        let third = TestVal {
            epoch: 1,
            payload: 30,
        };
        put_test_value(&object_store, 1, &first).await;
        store.try_read_latest_unchecked().await.unwrap().unwrap();

        put_test_value(&object_store, 2, &second).await;
        put_test_value(&object_store, 3, &third).await;

        let latest = store.try_read_latest_unchecked().await.unwrap().unwrap();
        assert_eq!((MonotonicId::new(3), third), latest);
        assert_eq!(1, object_store.list_calls.load(Ordering::SeqCst));
        assert_eq!(
            Some(MonotonicId::new(3)),
            store.latest.lock().as_ref().map(|(id, _)| *id)
        );
    }

    #[tokio::test]
    async fn test_latest_read_falls_back_to_list_after_four_probes() {
        let (object_store, store) = new_counting_protocol();
        let first = TestVal {
            epoch: 1,
            payload: 1,
        };
        put_test_value(&object_store, 1, &first).await;
        store.try_read_latest_unchecked().await.unwrap().unwrap();
        assert_eq!(1, object_store.list_calls.load(Ordering::SeqCst));

        for id in 2..=8 {
            let value = TestVal {
                epoch: 1,
                payload: id,
            };
            put_test_value(&object_store, id, &value).await;
        }

        let gets = object_store.get_opts_calls.load(Ordering::SeqCst);
        let latest = store.try_read_latest_unchecked().await.unwrap().unwrap();

        assert_eq!(MonotonicId::new(8), latest.0);
        assert_eq!(8, latest.1.payload);
        assert_eq!(2, object_store.list_calls.load(Ordering::SeqCst));
        assert_eq!(
            gets + 5,
            object_store.get_opts_calls.load(Ordering::SeqCst),
            "the warm read should issue four probes and GET the object selected by LIST"
        );
    }

    #[tokio::test]
    async fn test_latest_read_reuses_cached_bytes_after_four_probes() {
        let (object_store, store) = new_counting_protocol();
        let first = TestVal {
            epoch: 1,
            payload: 1,
        };
        put_test_value(&object_store, 1, &first).await;
        store.try_read_latest_unchecked().await.unwrap().unwrap();

        for id in 2..=5 {
            let value = TestVal {
                epoch: 1,
                payload: id,
            };
            put_test_value(&object_store, id, &value).await;
        }

        let gets = object_store.get_opts_calls.load(Ordering::SeqCst);
        let latest = store.try_read_latest_unchecked().await.unwrap().unwrap();

        assert_eq!(MonotonicId::new(5), latest.0);
        assert_eq!(5, latest.1.payload);
        assert_eq!(2, object_store.list_calls.load(Ordering::SeqCst));
        assert_eq!(
            gets + 4,
            object_store.get_opts_calls.load(Ordering::SeqCst),
            "the LIST fallback should reuse the bytes from the fourth probe"
        );
    }

    #[tokio::test]
    async fn test_latest_read_invalidates_cache_when_list_is_empty() {
        let (object_store, store) = new_counting_protocol();
        let first = TestVal {
            epoch: 1,
            payload: 1,
        };
        put_test_value(&object_store, 1, &first).await;
        store.try_read_latest_unchecked().await.unwrap().unwrap();

        for id in 2..=5 {
            let value = TestVal {
                epoch: 1,
                payload: id,
            };
            put_test_value(&object_store, id, &value).await;
        }
        object_store.list_empty.store(true, Ordering::SeqCst);

        let latest = store.try_read_latest_unchecked().await.unwrap();

        assert!(latest.is_none());
        assert!(store.latest.lock().is_none());
    }

    #[tokio::test]
    async fn test_successful_write_populates_latest_cache() {
        let (object_store, store) = new_counting_protocol();
        let expected = TestVal {
            epoch: 1,
            payload: 10,
        };

        let id = store.write(None, &expected).await.unwrap();
        let latest = store.try_read_latest().await.unwrap().unwrap();

        assert_eq!((id, expected), latest);
        assert_eq!(0, object_store.list_calls.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn test_boundary_rejection_invalidates_latest_cache() {
        let (_, store) = new_counting_protocol();
        let value = TestVal {
            epoch: 1,
            payload: 10,
        };
        let id = store.write(None, &value).await.unwrap();
        store.advance(id).await.unwrap();

        let error = store.check(id).await.unwrap_err();

        assert!(matches!(
            error,
            TransactionalObjectError::ObjectVersionExists
        ));
        assert!(store.latest.lock().is_none());
    }

    #[tokio::test]
    async fn test_boundary_advance_invalidates_cached_entries_through_boundary() {
        let (_, store) = new_counting_protocol();
        let first_id = store
            .write(
                None,
                &TestVal {
                    epoch: 1,
                    payload: 10,
                },
            )
            .await
            .unwrap();
        let second_id = store
            .write(
                Some(first_id),
                &TestVal {
                    epoch: 1,
                    payload: 20,
                },
            )
            .await
            .unwrap();

        store.advance(first_id).await.unwrap();
        assert_eq!(
            Some(second_id),
            store.latest.lock().as_ref().map(|(id, _)| *id)
        );

        store.advance(second_id).await.unwrap();
        assert!(store.latest.lock().is_none());
    }

    /// Validate that try_read_latest retries when a listed file is missing on read.
    #[tokio::test]
    async fn test_try_read_latest_retries_missing_listed_file() {
        let expected = TestVal {
            epoch: 7,
            payload: 42,
        };
        let missing_id = 1u64;
        let present_id = 2u64;

        let inner = InMemory::new();
        let codec = TestValCodec;
        let present_path = Path::from(format!("{:020}.val", present_id));
        inner
            .put(
                &present_path,
                PutPayload::from_bytes(codec.encode(&expected)),
            )
            .await
            .unwrap();

        let flaky_store = Arc::new(FlakyListStore::new(inner, missing_id, present_id, "val"));
        let object_store: Arc<dyn ObjectStore> = flaky_store.clone();
        let store = ObjectStoreSequencedStorageProtocol {
            object_store,
            dir_path: Path::default(),
            codec: Box::new(TestValCodec),
            file_suffix: "val",
            boundary: Arc::new(ObjectStoreBoundaryObject::new(
                &Path::from("/root"),
                flaky_store.clone(),
                "test",
            )),
            latest: parking_lot::Mutex::new(None),
        };

        let latest = store.try_read_latest().await.unwrap().unwrap();
        assert_eq!(present_id, latest.0.id());
        assert_eq!(expected, latest.1);
        assert!(
            flaky_store.list_calls.load(Ordering::SeqCst) >= 2,
            "expected try_read_latest to retry after a missing read"
        );
    }
}
