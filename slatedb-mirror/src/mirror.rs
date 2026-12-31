//! A policy-driven local mirror of whole objects from an [`ObjectStore`].
//!
//! [`ObjectStoreMirror`] implements the object-store API and keeps local copies
//! with the same bytes as their remote objects. A [`MirrorPolicy`] selects the
//! read and write routes. The mirror handles local files, downloads, and cleanup.
//! The policy decides which objects to keep and when callers can read them locally.
//!
//! Use [`ObjectStoreMirror::builder`] to choose a local directory, a remote store,
//! and a policy. [`ObjectStoreMirrorBuilder::build`] recovers local copies and
//! starts the background tasks. Policies use a [`MirrorHandle`] to fetch,
//! prefetch, and evict objects.
//!
//! Mirrored paths must never be overwritten. Local copies are disposable and
//! require callers to detect corruption. See [`ObjectStoreMirror`] for routing,
//! error handling, lifecycle details, and a complete example.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::future;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use slatedb_common::clock::{DefaultSystemClock, SystemClock};

use crate::error::MIRROR_STORE_NAME;
use crate::inner::{local_error, Inner};
use crate::layout::{LocalName, LocalObject, LOCK_FILE};
use crate::multipart::{self, committed};
use crate::ordering::OpKind;
use crate::retry::Retry;
use crate::startup::{recover, warm};
use crate::{scan, MirrorError, MirrorHandle, MirrorPolicy, MultipartRoute, ReadRoute, WriteRoute};
use slatedb_common::vfs::{StdVfs, Vfs};

/// The default for [`ObjectStoreMirrorBuilder::with_download_concurrency`].
pub const DEFAULT_DOWNLOAD_CONCURRENCY: usize = 8;

/// The default for [`ObjectStoreMirrorBuilder::with_remote_scan_interval`].
pub const DEFAULT_REMOTE_SCAN_INTERVAL: Duration = Duration::from_secs(600);

/// Wraps a route error or a read's `observe` error from the policy in
/// `MirrorError::Policy`, unless it's already a mirror error.
fn policy_error(err: object_store::Error) -> object_store::Error {
    if MirrorError::find(&err).is_some() {
        err
    } else {
        MirrorError::Policy {
            source: Box::new(err),
        }
        .into()
    }
}

fn range_error(source: impl std::error::Error + Send + Sync + 'static) -> object_store::Error {
    object_store::Error::Generic {
        store: MIRROR_STORE_NAME,
        source: Box::new(source),
    }
}

fn bytes_payload(bytes: Bytes) -> GetResultPayload {
    GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed())
}

/// An [`ObjectStore`] wrapper that keeps whole objects in a local directory.
///
/// The remote store holds the authoritative objects. Local copies contain the
/// same bytes, without splitting objects into blocks or changing their format.
/// A [`MirrorPolicy`] chooses which objects to mirror. The mirror does not impose
/// a size limit or automatically evict objects to reclaim disk space.
///
/// # Read and write routes
///
/// A [`MirrorPolicy`] selects how each request uses the remote store and
/// local copies:
///
/// - GET and HEAD use [`ReadRoute`].
/// - PUT uses [`WriteRoute`].
/// - Multipart uploads use [`MultipartRoute`].
///
/// The `Observe` routes pass the whole object to [`MirrorPolicy::observe`].
/// Multipart uploads do not support observation.
///
/// Policies manage local copies through [`MirrorHandle`]:
///
/// - [`fetch`](MirrorHandle::fetch) waits for a local copy.
/// - [`prefetch`](MirrorHandle::prefetch) schedules a background download.
/// - [`evict`](MirrorHandle::evict) removes a local copy.
///
/// Fetching an existing local copy does not refresh it. Use
/// [`ReadRoute::Refetch`] to replace it.
///
/// Downloads, mirrored writes, deletes, and evictions coordinate per path.
/// A later download or mirrored write can cancel an eviction that has not started.
///
/// Listings always use the remote store. Deletes remove the remote object and
/// its local copy. Copy and rename operations return [`MirrorError::Unsupported`].
///
/// # Object lifetime and local integrity
///
/// Policies must only mirror paths that are never overwritten. The mirror does
/// not track remote updates to existing objects. Route mutable objects through
/// `Remote` or `Observe`.
///
/// Local copies are disposable. The default [`StdVfs`] flushes writes without
/// syncing them to disk. Local reads can return corrupted bytes without an
/// error, including after a machine crash. Startup checks metadata, filenames,
/// and file sizes, but does not check object contents.
///
/// Callers must detect corruption and signal their policy to route a retry
/// through [`ReadRoute::Refetch`]. Repeating a [`ReadRoute::Local`] read does
/// not repair the local copy. Callers must also check the refetched data for
/// corruption and limit the number of retries.
///
/// # Startup and background tasks
///
/// Call [`ObjectStoreMirrorBuilder::build`] inside a Tokio runtime. It creates
/// the local directory, acquires its exclusive lock, and recovers complete local
/// copies. Use a dedicated directory for each mirror and remote store.
///
/// The builder starts [`MirrorPolicy::run`] and a periodic remote scan. The scan
/// removes local copies of objects deleted remotely. It does not download new
/// objects or refresh existing copies. The scan requires strongly consistent
/// remote reads, writes, deletes, and listings. If the remote store lacks these
/// guarantees, disable the scan with
/// [`with_remote_scan_interval(None)`](ObjectStoreMirrorBuilder::with_remote_scan_interval).
///
/// The defaults allow [eight concurrent downloads](DEFAULT_DOWNLOAD_CONCURRENCY)
/// and [a remote scan every ten minutes](DEFAULT_REMOTE_SCAN_INTERVAL). Downloads
/// and remote scan listings retry transient errors without a limit by default.
/// Use [`ObjectStoreMirrorBuilder::with_max_retries`] to bound these retries.
///
/// Dropping the last `Arc<ObjectStoreMirror>` cancels the background tasks.
/// Cloned [`MirrorHandle`] values keep the local state and directory lock alive
/// until those handles are also dropped.
///
/// # Errors
///
/// Mirror errors travel inside [`object_store::Error`]. Use [`MirrorError::find`]
/// to recover the specific error from its source chain.
/// [`MirrorError::WriteCommitted`] means that the remote write succeeded, but
/// local installation or the observation hook failed. Account for that remote
/// write before deciding whether to retry it.
///
/// # Example
///
/// This policy mirrors every write and serves every read locally. It assumes
/// that callers write each path once. Existing remote objects need an explicit
/// [`MirrorHandle::fetch`] before a local read.
///
/// ```
/// use std::sync::Arc;
///
/// use async_trait::async_trait;
/// use object_store::memory::InMemory;
/// use object_store::path::Path;
/// use object_store::{
///     GetOptions, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions,
/// };
/// use slatedb_mirror::{MirrorPolicy, MultipartRoute, ObjectStoreMirror, ReadRoute, WriteRoute};
///
/// struct ImmutableObjects;
///
/// #[async_trait]
/// impl MirrorPolicy for ImmutableObjects {
///     fn read_route(&self, _: &Path, _: &GetOptions) -> object_store::Result<ReadRoute> {
///         Ok(ReadRoute::Local)
///     }
///
///     fn put_route(&self, _: &Path, _: &PutOptions) -> object_store::Result<WriteRoute> {
///         Ok(WriteRoute::Mirror)
///     }
///
///     fn put_multipart_route(
///         &self,
///         _: &Path,
///         _: &PutMultipartOptions,
///     ) -> object_store::Result<MultipartRoute> {
///         Ok(MultipartRoute::Mirror)
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let local_dir = tempfile::tempdir()?;
/// let remote: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
/// let mirror = ObjectStoreMirror::builder(
///     local_dir.path(),
///     remote,
///     Arc::new(ImmutableObjects),
/// )
/// .build()
/// .await?;
///
/// let path = Path::from("objects/first.bin");
/// mirror.put(&path, "hello".into()).await?;
/// assert!(mirror.handle().contains(&path));
/// let bytes = mirror.get(&path).await?.bytes().await?;
/// assert_eq!(bytes.as_ref(), b"hello");
/// # Ok(())
/// # }
/// ```
pub struct ObjectStoreMirror {
    pub(crate) inner: Arc<Inner>,
}

impl ObjectStoreMirror {
    pub fn builder(
        local_dir: impl Into<PathBuf>,
        object_store: Arc<dyn ObjectStore>,
        policy: Arc<dyn MirrorPolicy>,
    ) -> ObjectStoreMirrorBuilder {
        ObjectStoreMirrorBuilder {
            local_dir: local_dir.into(),
            remote: object_store,
            policy,
            vfs: Arc::new(StdVfs::new()),
            clock: Arc::new(DefaultSystemClock::new()),
            download_concurrency: DEFAULT_DOWNLOAD_CONCURRENCY,
            remote_scan_interval: Some(DEFAULT_REMOTE_SCAN_INTERVAL),
            max_retries: None,
        }
    }

    /// A handle to this mirror, like the one the policy gets.
    pub fn handle(&self) -> MirrorHandle {
        MirrorHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    async fn get_observed(
        &self,
        location: &Path,
        mut options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let inner = &self.inner;
        if options.head {
            return inner.remote.get_opts(location, options).await;
        }
        // `observe` needs the whole object. A `NotModified` or other error
        // returns here, before `observe`.
        let range = options.range.take();
        let result = inner.remote.get_opts(location, options).await?;
        let meta = result.meta.clone();
        let attributes = result.attributes.clone();
        let extensions = result.extensions.clone();
        let bytes = result.bytes().await?;
        let range = match range {
            Some(range) => range.as_range(bytes.len() as u64).map_err(range_error)?,
            None => 0..bytes.len() as u64,
        };
        // An `observe` error can be about another object that `observe`
        // fetched. Wrap it, so that an error like `NotFound` is not read as a
        // missing `location`.
        inner
            .policy
            .observe(location, &bytes, &self.handle())
            .await
            .map_err(policy_error)?;
        Ok(GetResult {
            payload: bytes_payload(bytes.slice(range.start as usize..range.end as usize)),
            meta,
            range,
            attributes,
            extensions,
        })
    }

    async fn get_local(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let inner = &self.inner;
        let Some(object) = inner.local(location) else {
            return Err(MirrorError::NotLocal {
                path: location.clone(),
            }
            .into());
        };
        inner.read_local(location, &object, &options).await
    }

    async fn get_refetched(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let inner = &self.inner;
        let ticket = inner
            .ordering
            .register(location, OpKind::Download)
            .expect("downloads are always queued");
        ticket.ready().await;
        let object = inner.download(location).await?;
        // Keep the ticket until the read is done, so an eviction can't remove
        // the file underneath it.
        let result = inner.read_local(location, &object, &options).await;
        drop(ticket);
        result
    }

    async fn put_mirrored(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let inner = &self.inner;
        let name = LocalName::new(location);
        inner.prefixes.lock().check_or_insert(&name)?;
        let ticket = inner
            .ordering
            .register(location, OpKind::Write)
            .expect("writes are always queued");
        ticket.ready().await;

        let size = payload.content_length() as u64;
        let attributes = opts.attributes.clone();
        let temp = inner.temp_file(&name);
        let (local, remote) = future::join(
            inner.write_payload(&temp.path, &payload),
            inner.remote.put_opts(location, payload.clone(), opts),
        )
        .await;
        let put = match remote {
            Ok(put) => put,
            Err(err) => {
                temp.remove().await;
                return Err(err);
            }
        };
        if let Err(err) = local {
            temp.remove().await;
            return Err(committed(location, local_error(err)));
        }

        let object = LocalObject {
            meta: ObjectMeta {
                location: location.clone(),
                last_modified: inner.clock.now(),
                size,
                e_tag: put.e_tag.clone(),
                version: put.version.clone(),
            },
            attributes,
        };
        inner
            .install(location, &name, temp, object)
            .await
            .map_err(|err| committed(location, err))?;
        drop(ticket);
        Ok(put)
    }
}

impl Drop for ObjectStoreMirror {
    fn drop(&mut self) {
        self.inner.shutdown.cancel();
    }
}

impl fmt::Debug for ObjectStoreMirror {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStoreMirror")
            .field("root", &self.inner.root)
            .field("remote", &self.inner.remote)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for ObjectStoreMirror {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ObjectStoreMirror({})", self.inner.remote)
    }
}

#[async_trait]
impl ObjectStore for ObjectStoreMirror {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let inner = &self.inner;
        let route = inner
            .policy
            .put_route(location, &opts)
            .map_err(policy_error)?;
        match route {
            WriteRoute::Remote => inner.remote.put_opts(location, payload, opts).await,
            WriteRoute::Observe => {
                let bytes = Bytes::from(payload.clone());
                let put = inner.remote.put_opts(location, payload, opts).await?;
                inner
                    .policy
                    .observe(location, &bytes, &self.handle())
                    .await
                    .map_err(|err| committed(location, err))?;
                Ok(put)
            }
            WriteRoute::Mirror => self.put_mirrored(location, payload, opts).await,
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let inner = &self.inner;
        let route = inner
            .policy
            .put_multipart_route(location, &opts)
            .map_err(policy_error)?;
        match route {
            MultipartRoute::Remote => inner.remote.put_multipart_opts(location, opts).await,
            MultipartRoute::Mirror => multipart::start(Arc::clone(inner), location, opts).await,
        }
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let inner = &self.inner;
        let route = inner
            .policy
            .read_route(location, &options)
            .map_err(policy_error)?;
        match route {
            ReadRoute::Remote => inner.remote.get_opts(location, options).await,
            ReadRoute::Observe => self.get_observed(location, options).await,
            ReadRoute::Local => self.get_local(location, options).await,
            ReadRoute::Refetch => self.get_refetched(location, options).await,
        }
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let inner = Arc::clone(&self.inner);
        locations
            .then(move |location| {
                let inner = Arc::clone(&inner);
                async move {
                    let location = location?;
                    inner.delete(&location).await?;
                    Ok(location)
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.remote.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.remote.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.remote.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        _from: &Path,
        _to: &Path,
        _options: CopyOptions,
    ) -> object_store::Result<()> {
        Err(MirrorError::Unsupported { operation: "copy" }.into())
    }

    async fn rename_opts(
        &self,
        _from: &Path,
        _to: &Path,
        _options: RenameOptions,
    ) -> object_store::Result<()> {
        Err(MirrorError::Unsupported {
            operation: "rename",
        }
        .into())
    }
}

/// Configures and builds an [`ObjectStoreMirror`].
pub struct ObjectStoreMirrorBuilder {
    local_dir: PathBuf,
    remote: Arc<dyn ObjectStore>,
    policy: Arc<dyn MirrorPolicy>,
    vfs: Arc<dyn Vfs>,
    clock: Arc<dyn SystemClock>,
    download_concurrency: usize,
    remote_scan_interval: Option<Duration>,
    max_retries: Option<u32>,
}

impl fmt::Debug for ObjectStoreMirrorBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStoreMirrorBuilder")
            .field("local_dir", &self.local_dir)
            .field("remote", &self.remote)
            .field("vfs", &self.vfs)
            .field("download_concurrency", &self.download_concurrency)
            .field("remote_scan_interval", &self.remote_scan_interval)
            .field("max_retries", &self.max_retries)
            .finish_non_exhaustive()
    }
}

impl ObjectStoreMirrorBuilder {
    /// Sets the virtual filesystem used for local I/O. The default is
    /// [`StdVfs`].
    ///
    /// On Linux, build `slatedb-mirror` with the `io_uring` feature and pass
    /// `Arc::new(UringDirectVfs::new(UringDirectVfsOptions::default())?)` to
    /// read local files through `io_uring` with `O_DIRECT`.
    pub fn with_vfs(mut self, vfs: Arc<dyn Vfs>) -> Self {
        self.vfs = vfs;
        self
    }

    /// Sets the maximum number of concurrent downloads used by `fetch`,
    /// `prefetch`, and `Refetch`. The default is
    /// [`DEFAULT_DOWNLOAD_CONCURRENCY`].
    pub fn with_download_concurrency(mut self, concurrency: usize) -> Self {
        self.download_concurrency = concurrency;
        self
    }

    /// Sets the interval of the remote scan that removes local copies of
    /// objects deleted remotely. The default is
    /// [`DEFAULT_REMOTE_SCAN_INTERVAL`]. `None` disables the scan.
    ///
    /// The scan assumes strongly consistent reads, writes, deletes, and
    /// listings. Disable it if the remote store doesn't provide them.
    pub fn with_remote_scan_interval(mut self, interval: Option<Duration>) -> Self {
        self.remote_scan_interval = interval;
        self
    }

    /// Sets the clock used for retry backoff, the remote scan, and the
    /// last-modified time of mirrored writes. The default uses Tokio's clock.
    pub fn with_system_clock(mut self, clock: Arc<dyn SystemClock>) -> Self {
        self.clock = clock;
        self
    }

    /// Sets how many times the mirror retries a transient error from its own
    /// remote calls (downloads and remote-scan LISTs). The default, `None`,
    /// retries forever, like SlateDB's `object_store_max_retries`.
    pub fn with_max_retries(mut self, max_retries: Option<u32>) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Validates the configuration, acquires the cache-directory lock, cleans
    /// invalid local entries, and spawns the warm of the remaining local
    /// copies, the remote scan, and `MirrorPolicy::run`.
    pub async fn build(self) -> object_store::Result<Arc<ObjectStoreMirror>> {
        let invalid = |message: &str| -> object_store::Error {
            MirrorError::InvalidConfig {
                message: message.to_string(),
            }
            .into()
        };
        if self.download_concurrency == 0 {
            return Err(invalid("download_concurrency must be greater than zero"));
        }
        if self.remote_scan_interval == Some(Duration::ZERO) {
            return Err(invalid("remote_scan_interval must be greater than zero"));
        }
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| invalid("the mirror must be built inside a Tokio runtime"))?;

        self.vfs
            .create_dir_all(&self.local_dir)
            .await
            .map_err(local_error)?;
        let lock = self
            .vfs
            .lock(&self.local_dir.join(LOCK_FILE))
            .await
            .map_err(local_error)?;
        let recovered = recover(self.vfs.as_ref(), &self.local_dir).await?;

        let inner = Arc::new(Inner::new(
            self.local_dir,
            self.remote,
            self.policy,
            self.vfs,
            Arc::clone(&self.clock),
            Retry::new(self.clock, self.max_retries),
            runtime,
            recovered.entries,
            recovered.prefixes,
            self.download_concurrency,
            lock,
        ));
        inner.spawn(warm(
            Arc::clone(&inner.vfs),
            inner.root.clone(),
            &inner.entries.lock(),
        ));
        if let Some(interval) = self.remote_scan_interval {
            inner.spawn(scan::run(Arc::clone(&inner), interval));
        }
        let handle = MirrorHandle {
            inner: Arc::clone(&inner),
        };
        inner.spawn(Arc::clone(&inner.policy).run(handle));
        Ok(Arc::new(ObjectStoreMirror { inner }))
    }
}

/// Mirrors every object. For unit tests.
#[cfg(test)]
struct MirrorAll;

#[cfg(test)]
#[async_trait]
impl MirrorPolicy for MirrorAll {
    fn read_route(&self, _path: &Path, _options: &GetOptions) -> object_store::Result<ReadRoute> {
        Ok(ReadRoute::Local)
    }

    fn put_route(&self, _path: &Path, _options: &PutOptions) -> object_store::Result<WriteRoute> {
        Ok(WriteRoute::Mirror)
    }

    fn put_multipart_route(
        &self,
        _path: &Path,
        _options: &PutMultipartOptions,
    ) -> object_store::Result<MultipartRoute> {
        Ok(MultipartRoute::Mirror)
    }
}

#[cfg(test)]
impl ObjectStoreMirror {
    /// Builds a mirror of `remote` in `root` that mirrors every object and has
    /// no remote scan. For unit tests.
    pub(crate) async fn for_test(
        root: &std::path::Path,
        remote: Arc<dyn ObjectStore>,
    ) -> Arc<Self> {
        Self::builder(root, remote, Arc::new(MirrorAll))
            .with_remote_scan_interval(None)
            .build()
            .await
            .unwrap()
    }
}

#[cfg(test)]
mod tests {
    //! End-to-end tests of `ObjectStoreMirror` over an in-memory remote store.

    use std::collections::BTreeSet;
    use std::fmt;
    use std::path::{Path as StdPath, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;
    use futures::stream::BoxStream;
    use futures::TryStreamExt;
    use md5::{Digest, Md5};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
        ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload,
        PutResult,
    };
    use parking_lot::Mutex;
    use tokio::sync::Semaphore;

    use crate::{
        MirrorError, MirrorHandle, MirrorPolicy, MultipartRoute, ReadRoute, StdVfs, Vfs, VfsEntry,
        VfsLock, VfsWriter, WriteRoute,
    };

    use super::ObjectStoreMirror;

    /// An in-memory store that counts GETs and can fail or hold them.
    #[derive(Debug, Default)]
    struct TestStore {
        inner: InMemory,
        /// Full-object GETs (not HEADs).
        gets: AtomicUsize,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        /// Fail this many upcoming GETs with a transient error.
        fail_gets: AtomicUsize,
        /// When set, each GET takes a permit first.
        gate: Mutex<Option<Arc<Semaphore>>>,
        /// PUTs started.
        puts: AtomicUsize,
        /// When set, each PUT takes a permit first.
        put_gate: Mutex<Option<Arc<Semaphore>>>,
    }

    impl fmt::Display for TestStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "TestStore")
        }
    }

    #[async_trait]
    impl ObjectStore for TestStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            let gate = self.put_gate.lock().clone();
            if let Some(gate) = gate {
                gate.acquire().await.unwrap().forget();
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if options.head {
                return self.inner.get_opts(location, options).await;
            }
            self.gets.fetch_add(1, Ordering::SeqCst);
            let in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(in_flight, Ordering::SeqCst);
            let gate = self.gate.lock().clone();
            if let Some(gate) = gate {
                gate.acquire().await.unwrap().forget();
            }
            let result = if self
                .fail_gets
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                Err(object_store::Error::Generic {
                    store: "TestStore",
                    source: "transient".into(),
                })
            } else {
                self.inner.get_opts(location, options).await
            };
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            result
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A [`StdVfs`] whose writes can be held.
    #[derive(Debug, Default)]
    struct GatedVfs {
        inner: StdVfs,
        /// When set, each write takes a permit first.
        write_gate: Arc<Mutex<Option<Arc<Semaphore>>>>,
        /// Writes that have waited on the gate.
        held_writes: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Vfs for GatedVfs {
        async fn create_dir_all(&self, path: &StdPath) -> std::io::Result<()> {
            self.inner.create_dir_all(path).await
        }

        async fn lock(&self, path: &StdPath) -> std::io::Result<Box<dyn VfsLock>> {
            self.inner.lock(path).await
        }

        async fn list(&self, dir: &StdPath) -> std::io::Result<Vec<VfsEntry>> {
            self.inner.list(dir).await
        }

        async fn read_range(
            &self,
            path: &StdPath,
            range: std::ops::Range<u64>,
        ) -> std::io::Result<Bytes> {
            self.inner.read_range(path, range).await
        }

        async fn read(&self, path: &StdPath) -> std::io::Result<Bytes> {
            self.inner.read(path).await
        }

        async fn create(&self, path: &StdPath) -> std::io::Result<Box<dyn VfsWriter>> {
            Ok(Box::new(GatedWriter {
                inner: self.inner.create(path).await?,
                gate: Arc::clone(&self.write_gate),
                held: Arc::clone(&self.held_writes),
            }))
        }

        async fn rename(&self, from: &StdPath, to: &StdPath) -> std::io::Result<()> {
            self.inner.rename(from, to).await
        }

        async fn remove(&self, path: &StdPath) -> std::io::Result<()> {
            self.inner.remove(path).await
        }

        async fn warm(&self, path: &StdPath) -> std::io::Result<bool> {
            self.inner.warm(path).await
        }
    }

    #[derive(Debug)]
    struct GatedWriter {
        inner: Box<dyn VfsWriter>,
        gate: Arc<Mutex<Option<Arc<Semaphore>>>>,
        held: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl VfsWriter for GatedWriter {
        async fn write(&mut self, bytes: Bytes) -> std::io::Result<()> {
            let gate = self.gate.lock().clone();
            if let Some(gate) = gate {
                self.held.fetch_add(1, Ordering::SeqCst);
                gate.acquire().await.unwrap().forget();
            }
            self.inner.write(bytes).await
        }

        async fn finish(&mut self) -> std::io::Result<()> {
            self.inner.finish().await
        }
    }

    /// Routes `*.manifest` through `Observe` and `*.sst` to the mirror. A
    /// manifest's body is a newline-separated list of paths to fetch.
    struct TestPolicy {
        sst_read: Mutex<ReadRoute>,
        fail_observe: AtomicBool,
        observed: Mutex<Vec<(Path, Bytes)>>,
        run_started: AtomicBool,
        run_stopped: Arc<AtomicBool>,
    }

    impl TestPolicy {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                sst_read: Mutex::new(ReadRoute::Local),
                fail_observe: AtomicBool::new(false),
                observed: Mutex::new(Vec::new()),
                run_started: AtomicBool::new(false),
                run_stopped: Arc::new(AtomicBool::new(false)),
            })
        }

        fn observed(&self) -> Vec<(Path, Bytes)> {
            self.observed.lock().clone()
        }
    }

    struct SetOnDrop(Arc<AtomicBool>);

    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl MirrorPolicy for TestPolicy {
        fn read_route(
            &self,
            path: &Path,
            _options: &GetOptions,
        ) -> object_store::Result<ReadRoute> {
            Ok(match path.extension() {
                Some("manifest") => ReadRoute::Observe,
                Some("sst") => *self.sst_read.lock(),
                Some("bad") => {
                    return Err(object_store::Error::Generic {
                        store: "TestPolicy",
                        source: "bad route".into(),
                    })
                }
                _ => ReadRoute::Remote,
            })
        }

        fn put_route(
            &self,
            path: &Path,
            _options: &PutOptions,
        ) -> object_store::Result<WriteRoute> {
            Ok(match path.extension() {
                Some("manifest") => WriteRoute::Observe,
                Some("sst") | Some("123") | Some("meta") => WriteRoute::Mirror,
                _ => WriteRoute::Remote,
            })
        }

        fn put_multipart_route(
            &self,
            path: &Path,
            _options: &PutMultipartOptions,
        ) -> object_store::Result<MultipartRoute> {
            Ok(match path.extension() {
                Some("sst") => MultipartRoute::Mirror,
                _ => MultipartRoute::Remote,
            })
        }

        async fn observe(
            &self,
            path: &Path,
            bytes: &Bytes,
            mirror: &MirrorHandle,
        ) -> object_store::Result<()> {
            self.observed.lock().push((path.clone(), bytes.clone()));
            if self.fail_observe.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "TestPolicy",
                    source: "observe failed".into(),
                });
            }
            let paths: Vec<Path> = std::str::from_utf8(bytes)
                .unwrap_or_default()
                .lines()
                .filter(|line| !line.is_empty())
                .map(Path::from)
                .collect();
            mirror.fetch(paths).await
        }

        async fn run(self: Arc<Self>, _mirror: MirrorHandle) {
            let _stopped = SetOnDrop(Arc::clone(&self.run_stopped));
            self.run_started.store(true, Ordering::SeqCst);
            std::future::pending::<()>().await;
        }
    }

    struct Fixture {
        _dir: tempfile::TempDir,
        root: PathBuf,
        store: Arc<TestStore>,
        policy: Arc<TestPolicy>,
        mirror: Arc<ObjectStoreMirror>,
    }

    impl Fixture {
        async fn new() -> Self {
            Self::with_concurrency(8).await
        }

        async fn with_concurrency(concurrency: usize) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("mirror");
            let store = Arc::new(TestStore::default());
            let policy = TestPolicy::new();
            let mirror = build(&root, &store, &policy, concurrency).await.unwrap();
            Self {
                _dir: dir,
                root,
                store,
                policy,
                mirror,
            }
        }

        fn handle(&self) -> MirrorHandle {
            self.mirror.handle()
        }

        fn files(&self) -> BTreeSet<String> {
            files(&self.root)
        }

        fn local_bytes(&self, path: &str) -> Vec<u8> {
            std::fs::read(self.root.join(data_file(path))).unwrap()
        }

        /// The files a set of complete local copies should leave behind.
        fn expected_files(&self, paths: &[&str]) -> BTreeSet<String> {
            let mut expected = BTreeSet::from(["LOCK".to_string()]);
            for path in paths {
                let data = data_file(path);
                expected.insert(format!("{data}.meta"));
                expected.insert(data);
            }
            expected
        }

        async fn put_remote(&self, path: &str, bytes: &'static [u8]) {
            self.store
                .put(&Path::from(path), PutPayload::from_static(bytes))
                .await
                .unwrap();
        }
    }

    async fn build(
        root: &StdPath,
        store: &Arc<TestStore>,
        policy: &Arc<TestPolicy>,
        concurrency: usize,
    ) -> object_store::Result<Arc<ObjectStoreMirror>> {
        ObjectStoreMirror::builder(
            root,
            Arc::clone(store) as Arc<dyn ObjectStore>,
            Arc::clone(policy) as Arc<dyn MirrorPolicy>,
        )
        .with_download_concurrency(concurrency)
        .with_remote_scan_interval(None)
        .build()
        .await
    }

    /// The local data file name for `path`: the hex MD5 of its parent, a `.`, and
    /// its file name. See `src/layout.rs`.
    fn data_file(path: &str) -> String {
        let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
        let prefix = hex::encode(Md5::digest(parent.as_bytes()));
        format!("{prefix}.{name}.obj")
    }

    fn files(root: &StdPath) -> BTreeSet<String> {
        std::fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect()
    }

    fn mirror_error(err: &object_store::Error) -> &MirrorError {
        MirrorError::find(err).unwrap_or_else(|| panic!("expected a MirrorError, got {err:?}"))
    }

    /// Polls `condition` until it holds, yielding to background tasks.
    async fn eventually(mut condition: impl FnMut() -> bool) {
        for _ in 0..1000 {
            if condition() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("condition never held");
    }

    const SST: &str = "db/compacted/01A.sst";
    const SST2: &str = "db/compacted/01B.sst";
    const MANIFEST: &str = "db/manifest/00001.manifest";

    #[tokio::test]
    async fn should_reject_invalid_options() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(TestStore::default());
        let policy = TestPolicy::new();

        let err = build(dir.path(), &store, &policy, 0).await.unwrap_err();
        assert!(matches!(
            mirror_error(&err),
            MirrorError::InvalidConfig { .. }
        ));

        let err = ObjectStoreMirror::builder(dir.path(), store, policy)
            .with_remote_scan_interval(Some(Duration::ZERO))
            .build()
            .await
            .unwrap_err();
        assert!(matches!(
            mirror_error(&err),
            MirrorError::InvalidConfig { .. }
        ));
    }

    #[tokio::test]
    async fn should_lock_directory_and_stop_background_tasks_on_drop() {
        let fixture = Fixture::new().await;
        eventually(|| fixture.policy.run_started.load(Ordering::SeqCst)).await;

        let err = build(&fixture.root, &fixture.store, &fixture.policy, 8)
            .await
            .unwrap_err();
        assert!(matches!(mirror_error(&err), MirrorError::Local { .. }));

        let Fixture {
            _dir,
            root,
            store,
            policy,
            mirror,
        } = fixture;
        drop(mirror);
        eventually(|| policy.run_stopped.load(Ordering::SeqCst)).await;

        // The lock is released once the background tasks let go of the state.
        let mut reopened = None;
        for _ in 0..100 {
            match build(&root, &store, &policy, 8).await {
                Ok(mirror) => {
                    reopened = Some(mirror);
                    break;
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
            }
        }
        assert!(reopened.is_some());
    }

    #[tokio::test]
    async fn should_pass_remote_routes_through() {
        let fixture = Fixture::new().await;
        let path = Path::from("db/wal/00001.wal");
        fixture
            .mirror
            .put(&path, PutPayload::from_static(b"wal"))
            .await
            .unwrap();

        assert_eq!(
            fixture
                .mirror
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
            "wal"
        );
        assert!(!fixture.handle().contains(&path));
        assert_eq!(fixture.files(), fixture.expected_files(&[]));

        let listed: Vec<_> = fixture
            .mirror
            .list(Some(&Path::from("db")))
            .try_collect()
            .await
            .unwrap();
        assert_eq!(listed.len(), 1);
    }

    #[tokio::test]
    async fn should_wrap_route_errors_in_policy_error() {
        let fixture = Fixture::new().await;
        let err = fixture
            .mirror
            .get(&Path::from("a/b.bad"))
            .await
            .unwrap_err();
        assert!(matches!(mirror_error(&err), MirrorError::Policy { .. }));
    }

    #[tokio::test]
    async fn should_mirror_puts_and_serve_local_reads() {
        let fixture = Fixture::new().await;
        let path = Path::from(SST);
        let put = fixture
            .mirror
            .put(&path, PutPayload::from_static(b"0123456789"))
            .await
            .unwrap();

        assert!(fixture.handle().contains(&path));
        assert_eq!(fixture.local_bytes(SST), b"0123456789");
        assert_eq!(fixture.files(), fixture.expected_files(&[SST]));

        // Served locally, without touching the remote store.
        let result = fixture
            .mirror
            .get_opts(
                &path,
                GetOptions {
                    range: Some(GetRange::Bounded(2..5)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(result.range, 2..5);
        assert_eq!(result.bytes().await.unwrap(), "234");
        assert!(fixture.mirror.get_range(&path, 20..30).await.is_err());
        let head = fixture.mirror.head(&path).await.unwrap();
        assert_eq!(head.size, 10);
        assert_eq!(head.e_tag, put.e_tag);
        assert_eq!(fixture.store.gets.load(Ordering::SeqCst), 0);

        // Preconditions are checked against the local metadata.
        let err = fixture
            .mirror
            .get_opts(
                &path,
                GetOptions {
                    if_none_match: put.e_tag.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, object_store::Error::NotModified { .. }));
    }

    #[cfg(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "riscv64",
            target_arch = "loongarch64",
            target_arch = "powerpc64"
        ),
        feature = "io_uring"
    ))]
    #[tokio::test]
    async fn should_serve_mirrored_ranges_with_uring_direct_vfs() {
        let dir = tempfile::tempdir().unwrap();
        let probe = dir.path().join("direct_probe");
        std::fs::write(&probe, [1u8; 4096]).unwrap();
        let vfs = Arc::new(crate::UringDirectVfs::new(Default::default()).unwrap());
        match vfs.read_range(&probe, 0..1).await {
            Ok(_) => {}
            Err(err)
                if matches!(
                    err.raw_os_error(),
                    Some(libc::EINVAL) | Some(libc::EOPNOTSUPP)
                ) =>
            {
                return;
            }
            Err(err) => panic!("unexpected direct-I/O probe error: {err}"),
        }
        let _ = std::fs::remove_file(&probe);
        let store = Arc::new(TestStore::default());
        let policy = TestPolicy::new();
        let mirror = ObjectStoreMirror::builder(dir.path().join("mirror"), store.clone(), policy)
            .with_vfs(vfs)
            .with_remote_scan_interval(None)
            .build()
            .await
            .unwrap();
        let path = Path::from("data/object.sst");
        let payload: Vec<u8> = (0..9000).map(|index| (index % 251) as u8).collect();
        mirror
            .put(&path, PutPayload::from(Bytes::copy_from_slice(&payload)))
            .await
            .unwrap();

        for range in [0..10, 4090..4110, 8990..9000] {
            let result = mirror
                .get_opts(
                    &path,
                    GetOptions {
                        range: Some(GetRange::Bounded(range.clone())),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                result.bytes().await.unwrap().as_ref(),
                &payload[range.start as usize..range.end as usize]
            );
        }
        assert_eq!(store.gets.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn should_return_not_local_on_local_miss() {
        let fixture = Fixture::new().await;
        fixture.put_remote(SST, b"remote only").await;

        let err = fixture.mirror.get(&Path::from(SST)).await.unwrap_err();
        assert!(matches!(mirror_error(&err), MirrorError::NotLocal { .. }));
        let err = fixture.mirror.head(&Path::from(SST)).await.unwrap_err();
        assert!(matches!(mirror_error(&err), MirrorError::NotLocal { .. }));
        assert_eq!(fixture.store.gets.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn should_not_write_remotely_when_put_fails_remotely() {
        let fixture = Fixture::new().await;
        fixture.put_remote(SST, b"first").await;

        let err = fixture
            .mirror
            .put_opts(
                &Path::from(SST),
                PutPayload::from_static(b"second"),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, object_store::Error::AlreadyExists { .. }));
        assert!(!fixture.handle().contains(&Path::from(SST)));
        assert_eq!(fixture.files(), fixture.expected_files(&[]));
    }

    #[tokio::test]
    async fn should_mirror_names_that_look_like_layout_suffixes() {
        let fixture = Fixture::new().await;
        eventually(|| fixture.policy.run_started.load(Ordering::SeqCst)).await;
        // `01A.sst.meta` and `01A.sst.123` look like the metadata and a temp
        // file of `01A.sst`.
        let objects: [(&str, &'static [u8]); 3] = [
            (SST, b"sst"),
            ("db/compacted/01A.sst.meta", b"meta"),
            ("db/compacted/01A.sst.123", b"temp"),
        ];
        for (path, bytes) in objects {
            fixture
                .mirror
                .put(&Path::from(path), PutPayload::from_static(bytes))
                .await
                .unwrap();
        }
        let paths = objects.map(|(path, _)| path);
        assert_eq!(fixture.files(), fixture.expected_files(&paths));
        for (path, bytes) in objects {
            assert_eq!(fixture.local_bytes(path), bytes, "{path}");
        }

        let Fixture {
            _dir,
            root,
            store,
            policy,
            mirror,
        } = fixture;
        drop(mirror);
        eventually(|| policy.run_stopped.load(Ordering::SeqCst)).await;
        let mut reopened = None;
        for _ in 0..100 {
            if let Ok(mirror) = build(&root, &store, &policy, 8).await {
                reopened = Some(mirror);
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let mirror = reopened.expect("mirror reopened");

        for path in paths {
            assert!(mirror.handle().contains(&Path::from(path)), "{path}");
        }
        assert_eq!(
            mirror
                .get(&Path::from(SST))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
            "sst"
        );
        assert_eq!(store.gets.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn should_observe_whole_objects_on_ranged_reads() {
        let fixture = Fixture::new().await;
        fixture.put_remote(SST, b"sst").await;
        fixture
            .put_remote(MANIFEST, b"db/compacted/01A.sst\n")
            .await;
        let manifest = Path::from(MANIFEST);

        let result = fixture
            .mirror
            .get_opts(
                &manifest,
                GetOptions {
                    range: Some(GetRange::Bounded(0..2)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(result.range, 0..2);
        assert_eq!(result.bytes().await.unwrap(), "db");
        assert_eq!(
            fixture.policy.observed(),
            vec![(manifest.clone(), Bytes::from("db/compacted/01A.sst\n"))]
        );

        // `observe` fetched the SST it listed.
        assert!(fixture.handle().contains(&Path::from(SST)));
        assert_eq!(fixture.local_bytes(SST), b"sst");

        // HEAD and bodiless conditional GETs skip `observe`.
        let meta = fixture.mirror.head(&manifest).await.unwrap();
        let err = fixture
            .mirror
            .get_opts(
                &manifest,
                GetOptions {
                    if_none_match: meta.e_tag,
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, object_store::Error::NotModified { .. }));
        assert_eq!(fixture.policy.observed().len(), 1);
    }

    #[tokio::test]
    async fn should_report_observe_failures() {
        let fixture = Fixture::new().await;
        fixture.policy.fail_observe.store(true, Ordering::SeqCst);
        let manifest = Path::from(MANIFEST);

        // Writes are durable, so the caller has to know.
        let err = fixture
            .mirror
            .put(&manifest, PutPayload::from_static(b""))
            .await
            .unwrap_err();
        assert!(matches!(
            mirror_error(&err),
            MirrorError::WriteCommitted { .. }
        ));
        assert!(fixture.store.head(&manifest).await.is_ok());

        // Reads wrap the policy's error.
        let err = fixture.mirror.get(&manifest).await.unwrap_err();
        assert!(matches!(mirror_error(&err), MirrorError::Policy { .. }));
        assert!(format!("{err:?}").contains("observe failed"));
    }

    #[tokio::test]
    async fn should_not_report_missing_object_as_missing_observed_read() {
        let fixture = Fixture::new().await;
        fixture
            .put_remote(MANIFEST, b"db/compacted/01A.sst\n")
            .await;

        let err = fixture.mirror.get(&Path::from(MANIFEST)).await.unwrap_err();
        let MirrorError::Policy { source } = mirror_error(&err) else {
            panic!("expected MirrorError::Policy, got {err:?}");
        };
        assert!(matches!(
            source.downcast_ref::<object_store::Error>(),
            Some(object_store::Error::NotFound { path, .. }) if path.contains(SST)
        ));
    }

    #[tokio::test]
    async fn should_refetch_and_replace_local_copy() {
        let fixture = Fixture::new().await;
        let path = Path::from(SST);
        fixture
            .mirror
            .put(&path, PutPayload::from_static(b"good bytes"))
            .await
            .unwrap();

        // Corrupt the local copy without changing its size.
        std::fs::write(fixture.root.join(data_file(SST)), b"bad bytes!").unwrap();

        *fixture.policy.sst_read.lock() = ReadRoute::Refetch;
        assert_eq!(fixture.mirror.get_range(&path, 0..4).await.unwrap(), "good");
        assert_eq!(fixture.local_bytes(SST), b"good bytes");
        assert_eq!(fixture.mirror.head(&path).await.unwrap().size, 10);
        assert_eq!(fixture.store.gets.load(Ordering::SeqCst), 2);
        assert_eq!(fixture.files(), fixture.expected_files(&[SST]));
    }

    #[tokio::test]
    async fn should_tee_multipart_uploads() {
        let fixture = Fixture::new().await;
        let path = Path::from(SST);
        let mut upload = fixture.mirror.put_multipart(&path).await.unwrap();

        // Complete the parts out of order; the local file still gets them in
        // order.
        let first = upload.put_part(PutPayload::from_static(b"aaaaa"));
        let second = upload.put_part(PutPayload::from_static(b"bbbbb"));
        let third = upload.put_part(PutPayload::from_static(b"ccccc"));
        third.await.unwrap();
        second.await.unwrap();
        first.await.unwrap();
        assert!(!fixture.handle().contains(&path));
        upload.complete().await.unwrap();

        assert!(fixture.handle().contains(&path));
        assert_eq!(fixture.local_bytes(SST), b"aaaaabbbbbccccc");
        assert_eq!(
            fixture
                .store
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
            "aaaaabbbbbccccc"
        );
        assert_eq!(fixture.mirror.head(&path).await.unwrap().size, 15);
        assert_eq!(fixture.files(), fixture.expected_files(&[SST]));
    }

    #[tokio::test]
    async fn should_remove_temp_file_when_multipart_upload_is_aborted_or_dropped() {
        let fixture = Fixture::new().await;
        let path = Path::from(SST);

        let mut upload = fixture.mirror.put_multipart(&path).await.unwrap();
        upload
            .put_part(PutPayload::from_static(b"part"))
            .await
            .unwrap();
        upload.abort().await.unwrap();
        assert_eq!(fixture.files(), fixture.expected_files(&[]));

        let mut upload = fixture.mirror.put_multipart(&path).await.unwrap();
        upload
            .put_part(PutPayload::from_static(b"part"))
            .await
            .unwrap();
        drop(upload);
        eventually(|| fixture.files() == fixture.expected_files(&[])).await;

        // The dropped upload released the path.
        fixture
            .mirror
            .put(&path, PutPayload::from_static(b"x"))
            .await
            .unwrap();
        assert!(fixture.handle().contains(&path));
    }

    #[tokio::test]
    async fn should_abort_multipart_upload_with_a_cancelled_part_mid_write() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("mirror");
        let store = Arc::new(TestStore::default());
        let policy = TestPolicy::new();
        let vfs = Arc::new(GatedVfs::default());
        let mirror = ObjectStoreMirror::builder(
            &root,
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            Arc::clone(&policy) as Arc<dyn MirrorPolicy>,
        )
        .with_remote_scan_interval(None)
        .with_vfs(Arc::clone(&vfs) as Arc<dyn Vfs>)
        .build()
        .await
        .unwrap();
        let path = Path::from(SST);
        let mut upload = mirror.put_multipart(&path).await.unwrap();

        // Cancel a part while its local write is held, the way
        // `WriteMultipart` drops its part tasks before aborting.
        let gate = Arc::new(Semaphore::new(0));
        *vfs.write_gate.lock() = Some(Arc::clone(&gate));
        let part = tokio::spawn(upload.put_part(PutPayload::from_static(b"part")));
        eventually(|| vfs.held_writes.load(Ordering::SeqCst) == 1).await;
        part.abort();
        let _ = part.await;

        tokio::time::timeout(Duration::from_secs(5), upload.abort())
            .await
            .expect("abort hung")
            .unwrap();
        eventually(|| files(&root) == BTreeSet::from(["LOCK".to_string()])).await;

        // The aborted upload released the path.
        *vfs.write_gate.lock() = None;
        mirror
            .put(&path, PutPayload::from_static(b"x"))
            .await
            .unwrap();
        assert!(mirror.handle().contains(&path));
    }

    #[tokio::test]
    async fn should_delete_local_and_remote_copies() {
        let fixture = Fixture::new().await;
        let path = Path::from(SST);
        fixture
            .mirror
            .put(&path, PutPayload::from_static(b"x"))
            .await
            .unwrap();

        fixture.mirror.delete(&path).await.unwrap();
        assert!(!fixture.handle().contains(&path));
        assert!(fixture.store.head(&path).await.is_err());
        assert_eq!(fixture.files(), fixture.expected_files(&[]));
    }

    #[tokio::test]
    async fn should_not_delete_remotely_before_earlier_mirrored_put() {
        let fixture = Fixture::new().await;
        let path = Path::from(SST);
        let gate = Arc::new(Semaphore::new(0));
        *fixture.store.put_gate.lock() = Some(Arc::clone(&gate));

        let mirror = Arc::clone(&fixture.mirror);
        let put_path = path.clone();
        let put =
            tokio::spawn(async move { mirror.put(&put_path, PutPayload::from_static(b"x")).await });
        eventually(|| fixture.store.puts.load(Ordering::SeqCst) == 1).await;

        let mirror = Arc::clone(&fixture.mirror);
        let delete_path = path.clone();
        let delete = tokio::spawn(async move { mirror.delete(&delete_path).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!delete.is_finished());

        gate.add_permits(1);
        put.await.unwrap().unwrap();
        delete.await.unwrap().unwrap();
        assert!(fixture.store.head(&path).await.is_err());
        assert!(!fixture.handle().contains(&path));
        assert_eq!(fixture.files(), fixture.expected_files(&[]));
    }

    #[tokio::test]
    async fn should_reject_copy_and_rename() {
        let fixture = Fixture::new().await;
        fixture.put_remote("a/b", b"x").await;
        let (from, to) = (Path::from("a/b"), Path::from("a/c"));

        let err = fixture.mirror.copy(&from, &to).await.unwrap_err();
        assert!(matches!(
            mirror_error(&err),
            MirrorError::Unsupported { .. }
        ));
        let err = fixture.mirror.rename(&from, &to).await.unwrap_err();
        assert!(matches!(
            mirror_error(&err),
            MirrorError::Unsupported { .. }
        ));
        assert!(fixture.store.head(&to).await.is_err());
    }

    #[tokio::test]
    async fn should_restore_local_copies_after_restart() {
        let fixture = Fixture::new().await;
        eventually(|| fixture.policy.run_started.load(Ordering::SeqCst)).await;
        let path = Path::from(SST);
        let put = fixture
            .mirror
            .put(&path, PutPayload::from_static(b"persisted"))
            .await
            .unwrap();

        let Fixture {
            _dir,
            root,
            store,
            policy,
            mirror,
        } = fixture;
        drop(mirror);
        eventually(|| policy.run_stopped.load(Ordering::SeqCst)).await;
        let mut reopened = None;
        for _ in 0..100 {
            if let Ok(mirror) = build(&root, &store, &policy, 8).await {
                reopened = Some(mirror);
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let mirror = reopened.expect("mirror reopened");

        assert!(mirror.handle().contains(&path));
        assert_eq!(mirror.head(&path).await.unwrap().e_tag, put.e_tag);
        assert_eq!(
            mirror.get(&path).await.unwrap().bytes().await.unwrap(),
            "persisted"
        );
        assert_eq!(store.gets.load(Ordering::SeqCst), 0);
    }

    /// A [`StdVfs`] that records the files it warms.
    #[derive(Debug, Default)]
    struct WarmRecordingVfs {
        inner: StdVfs,
        warmed: Mutex<Vec<PathBuf>>,
    }

    #[async_trait]
    impl Vfs for WarmRecordingVfs {
        async fn create_dir_all(&self, path: &StdPath) -> std::io::Result<()> {
            self.inner.create_dir_all(path).await
        }
        async fn lock(&self, path: &StdPath) -> std::io::Result<Box<dyn VfsLock>> {
            self.inner.lock(path).await
        }
        async fn list(&self, dir: &StdPath) -> std::io::Result<Vec<VfsEntry>> {
            self.inner.list(dir).await
        }
        async fn read_range(
            &self,
            path: &StdPath,
            range: std::ops::Range<u64>,
        ) -> std::io::Result<Bytes> {
            self.inner.read_range(path, range).await
        }
        async fn read(&self, path: &StdPath) -> std::io::Result<Bytes> {
            self.inner.read(path).await
        }
        async fn create(&self, path: &StdPath) -> std::io::Result<Box<dyn VfsWriter>> {
            self.inner.create(path).await
        }
        async fn rename(&self, from: &StdPath, to: &StdPath) -> std::io::Result<()> {
            self.inner.rename(from, to).await
        }
        async fn remove(&self, path: &StdPath) -> std::io::Result<()> {
            self.inner.remove(path).await
        }
        async fn warm(&self, path: &StdPath) -> std::io::Result<bool> {
            self.warmed.lock().push(path.to_path_buf());
            self.inner.warm(path).await
        }
    }

    #[tokio::test]
    async fn should_warm_recovered_local_copies_after_restart() {
        let fixture = Fixture::new().await;
        eventually(|| fixture.policy.run_started.load(Ordering::SeqCst)).await;
        for path in [SST, SST2] {
            fixture
                .mirror
                .put(&Path::from(path), PutPayload::from_static(b"persisted"))
                .await
                .unwrap();
        }
        let Fixture {
            _dir,
            root,
            store,
            policy,
            mirror,
        } = fixture;
        drop(mirror);
        eventually(|| policy.run_stopped.load(Ordering::SeqCst)).await;

        let vfs = Arc::new(WarmRecordingVfs::default());
        let mut reopened = None;
        for _ in 0..100 {
            let built = ObjectStoreMirror::builder(
                &root,
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                Arc::clone(&policy) as Arc<dyn MirrorPolicy>,
            )
            .with_vfs(Arc::clone(&vfs) as Arc<dyn Vfs>)
            .with_remote_scan_interval(None)
            .build()
            .await;
            if let Ok(mirror) = built {
                reopened = Some(mirror);
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _mirror = reopened.expect("mirror reopened");

        let expected: BTreeSet<_> = [SST, SST2]
            .iter()
            .map(|path| root.join(data_file(path)))
            .collect();
        // The warm runs in the background after `build` returns.
        eventually(|| vfs.warmed.lock().iter().cloned().collect::<BTreeSet<_>>() == expected).await;
    }

    #[tokio::test]
    async fn should_refetch_corrupt_local_copy_after_restart() {
        let fixture = Fixture::new().await;
        // The policy task must create its shutdown guard before the mirror is dropped.
        eventually(|| fixture.policy.run_started.load(Ordering::SeqCst)).await;
        let path = Path::from(SST);
        fixture
            .mirror
            .put(&path, PutPayload::from_static(b"good bytes"))
            .await
            .unwrap();

        let Fixture {
            _dir,
            root,
            store,
            policy,
            mirror,
        } = fixture;
        drop(mirror);
        eventually(|| policy.run_stopped.load(Ordering::SeqCst)).await;

        // Model corruption that startup's file-size check cannot detect.
        std::fs::write(root.join(data_file(SST)), b"bad bytes!").unwrap();
        let mut reopened = None;
        for _ in 0..100 {
            if let Ok(mirror) = build(&root, &store, &policy, 8).await {
                reopened = Some(mirror);
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let mirror = reopened.expect("mirror reopened");

        // Local reads succeed with corrupt bytes, even when repeated.
        assert!(mirror.handle().contains(&path));
        for _ in 0..2 {
            assert_eq!(
                mirror.get(&path).await.unwrap().bytes().await.unwrap(),
                "bad bytes!"
            );
        }
        assert_eq!(store.gets.load(Ordering::SeqCst), 0);

        // The caller signals its policy to refetch, then checks the result.
        *policy.sst_read.lock() = ReadRoute::Refetch;
        assert_eq!(
            mirror.get(&path).await.unwrap().bytes().await.unwrap(),
            "good bytes"
        );
        *policy.sst_read.lock() = ReadRoute::Local;
        assert_eq!(
            mirror.get(&path).await.unwrap().bytes().await.unwrap(),
            "good bytes"
        );
        assert_eq!(store.gets.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn should_dedupe_concurrent_fetches() {
        let fixture = Fixture::new().await;
        fixture.put_remote(SST, b"x").await;
        let gate = Arc::new(Semaphore::new(0));
        *fixture.store.gate.lock() = Some(Arc::clone(&gate));

        let first = tokio::spawn(fixture.handle().fetch([Path::from(SST)]));
        let second = tokio::spawn(fixture.handle().fetch([Path::from(SST)]));
        eventually(|| fixture.store.gets.load(Ordering::SeqCst) == 1).await;
        gate.add_permits(10);
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();

        assert_eq!(fixture.store.gets.load(Ordering::SeqCst), 1);
        assert!(fixture.handle().contains(&Path::from(SST)));

        // Already local, so no download.
        fixture.handle().fetch([Path::from(SST)]).await.unwrap();
        assert_eq!(fixture.store.gets.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn should_limit_download_concurrency() {
        let fixture = Fixture::with_concurrency(1).await;
        fixture.put_remote(SST, b"a").await;
        fixture.put_remote(SST2, b"b").await;
        let gate = Arc::new(Semaphore::new(0));
        *fixture.store.gate.lock() = Some(Arc::clone(&gate));

        let fetch = tokio::spawn(fixture.handle().fetch([Path::from(SST), Path::from(SST2)]));
        eventually(|| fixture.store.gets.load(Ordering::SeqCst) == 1).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(fixture.store.gets.load(Ordering::SeqCst), 1);

        gate.add_permits(10);
        fetch.await.unwrap().unwrap();
        assert_eq!(fixture.store.max_in_flight.load(Ordering::SeqCst), 1);
        assert!(fixture.handle().contains(&Path::from(SST2)));
    }

    #[tokio::test]
    async fn should_retry_transient_download_errors() {
        let fixture = Fixture::new().await;
        fixture.put_remote(SST, b"x").await;
        fixture.store.fail_gets.store(2, Ordering::SeqCst);

        fixture.handle().fetch([Path::from(SST)]).await.unwrap();
        assert_eq!(fixture.store.gets.load(Ordering::SeqCst), 3);
        assert_eq!(fixture.files(), fixture.expected_files(&[SST]));
    }

    #[tokio::test]
    async fn should_fail_fetch_of_missing_object() {
        let fixture = Fixture::new().await;
        let err = fixture.handle().fetch([Path::from(SST)]).await.unwrap_err();
        assert!(matches!(err, object_store::Error::NotFound { .. }));
        assert_eq!(fixture.files(), fixture.expected_files(&[]));
    }

    #[tokio::test]
    async fn should_evict_local_copies() {
        let fixture = Fixture::new().await;
        let path = Path::from(SST);
        fixture
            .mirror
            .put(&path, PutPayload::from_static(b"x"))
            .await
            .unwrap();

        fixture.handle().evict([path.clone()]);
        eventually(|| !fixture.handle().contains(&path)).await;
        eventually(|| fixture.files() == fixture.expected_files(&[])).await;
        // The remote copy is untouched.
        assert!(fixture.store.head(&path).await.is_ok());
    }

    #[tokio::test]
    async fn should_run_remote_scan_in_background() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(TestStore::default());
        let policy = TestPolicy::new();
        let mirror = ObjectStoreMirror::builder(
            dir.path(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            policy,
        )
        .with_remote_scan_interval(Some(Duration::from_millis(10)))
        .build()
        .await
        .unwrap();
        let path = Path::from(SST);
        mirror
            .put(&path, PutPayload::from_static(b"x"))
            .await
            .unwrap();

        store.delete(&path).await.unwrap();
        eventually(|| !mirror.handle().contains(&path)).await;
    }
}
