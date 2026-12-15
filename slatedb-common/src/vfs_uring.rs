//! A Linux `io_uring` VFS with direct I/O for local range reads.
//!
//! [`UringDirectVfs`] serves [`Vfs::read_range`] through `io_uring` and opens
//! files with `O_DIRECT`. It aligns every request to [`DIRECT_ALIGNMENT`]
//! bytes and slices the result back to the requested range, so callers can
//! pass any offset, including unaligned SST metadata near the end of a file.
//!
//! Non-range operations delegate to [`StdVfs`]. A `FdCache` keeps open
//! `O_DIRECT` file descriptors, and `remove` and `rename` evict cached
//! handles so deleted files release their inodes.
//!
//! This module does not implement mirror policy, retries, or caching of file
//! contents. It is built only on Linux with the `io_uring` feature.

use std::alloc::{alloc, dealloc, Layout};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::size_of;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;

use async_trait::async_trait;
use bytes::Bytes;
use io_uring::{opcode, types, IoUring};
use lru::LruCache;
use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::vfs::{StdVfs, Vfs, VfsEntry, VfsLock, VfsWriter};

/// Alignment required for direct I/O buffers, offsets, and lengths.
pub const DIRECT_ALIGNMENT: usize = 4096;

const DEFAULT_RING_ENTRIES: u32 = 256;
const DEFAULT_REACTOR_SHARDS: usize = 4;
const DEFAULT_MAX_OPEN_FDS: usize = 4096;
const WAKE_USER_DATA: u64 = 0;
const EAGER_WAKE_INFLIGHT: usize = 4;
const WAKE_BATCH_WATERMARK: usize = 8;

/// A page-aligned buffer for direct I/O.
///
/// The allocation is aligned to [`DIRECT_ALIGNMENT`] and its capacity is a
/// multiple of [`DIRECT_ALIGNMENT`]. Usually the buffer is owned by a reactor
/// while an `io_uring` read is in flight, and then returned and wrapped in
/// [`Bytes`] without another copy.
pub struct AlignedBuffer {
    ptr: NonNull<u8>,
    cap: usize,
    len: usize,
}

// SAFETY: The allocation is owned by this value and is not mutated through
// shared references.
unsafe impl Send for AlignedBuffer {}
unsafe impl Sync for AlignedBuffer {}

impl AlignedBuffer {
    /// Allocates a buffer whose capacity is at least `len` bytes, rounded up
    /// to a multiple of [`DIRECT_ALIGNMENT`].
    pub fn new(len: usize) -> io::Result<Self> {
        let cap = len
            .checked_next_multiple_of(DIRECT_ALIGNMENT)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "buffer is too large"))?;
        let ptr = if cap == 0 {
            NonNull::dangling()
        } else {
            let layout = Layout::from_size_align(cap, DIRECT_ALIGNMENT)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "buffer is too large"))?;
            // SAFETY: cap is nonzero and the layout is valid.
            let raw = unsafe { alloc(layout) };
            NonNull::new(raw).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "failed to allocate aligned buffer",
                )
            })?
        };
        Ok(Self { ptr, cap, len: 0 })
    }

    /// Returns the aligned capacity in bytes.
    pub fn capacity(&self) -> usize {
        self.cap
    }

    /// Returns the initialized length in bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns true when the buffer contains no bytes.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    fn as_mut_ptr_at(&mut self, offset: usize) -> *mut u8 {
        debug_assert!(offset <= self.cap);
        self.as_mut_ptr().wrapping_add(offset)
    }

    fn set_len(&mut self, len: usize) {
        debug_assert!(len <= self.cap);
        self.len = len;
    }
}

impl AsRef<[u8]> for AlignedBuffer {
    fn as_ref(&self) -> &[u8] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `len` is at most `cap` and covers initialized bytes.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

impl fmt::Debug for AlignedBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AlignedBuffer")
            .field("ptr", &self.ptr)
            .field("cap", &self.cap)
            .field("len", &self.len)
            .finish()
    }
}

impl Drop for AlignedBuffer {
    fn drop(&mut self) {
        if self.cap > 0 {
            if let Ok(layout) = Layout::from_size_align(self.cap, DIRECT_ALIGNMENT) {
                // SAFETY: The pointer was allocated with this layout in `new`.
                unsafe { dealloc(self.ptr.as_ptr(), layout) };
            }
        }
    }
}

/// Options for [`UringDirectVfs`].
#[derive(Debug, Clone)]
pub struct UringDirectVfsOptions {
    /// `io_uring` submission and completion queue size per reactor shard.
    pub ring_entries: u32,
    /// Number of reactor threads, each with its own `io_uring` ring.
    pub reactor_shards: usize,
    /// Maximum number of cached `O_DIRECT` file descriptors.
    pub max_open_fds: usize,
}

impl Default for UringDirectVfsOptions {
    fn default() -> Self {
        Self {
            ring_entries: DEFAULT_RING_ENTRIES,
            reactor_shards: DEFAULT_REACTOR_SHARDS,
            max_open_fds: DEFAULT_MAX_OPEN_FDS,
        }
    }
}

struct FdCacheState {
    entries: LruCache<PathBuf, Arc<File>>,
    generation: u64,
}

#[derive(Clone)]
struct FdCache {
    inner: Arc<Mutex<FdCacheState>>,
}

impl fmt::Debug for FdCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.inner.lock();
        f.debug_struct("FdCache")
            .field("len", &state.entries.len())
            .field("cap", &state.entries.cap())
            .finish()
    }
}

impl FdCache {
    fn new(max_open_fds: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(FdCacheState {
                entries: LruCache::new(
                    NonZeroUsize::new(max_open_fds).expect("max_open_fds must be nonzero"),
                ),
                generation: 0,
            })),
        }
    }

    fn len(&self) -> usize {
        self.inner.lock().entries.len()
    }

    fn capacity(&self) -> usize {
        self.inner.lock().entries.cap().get()
    }

    fn get_cached(&self, path: &Path) -> Option<Arc<File>> {
        self.inner.lock().entries.get(path).cloned()
    }

    #[cfg(test)]
    fn current_generation(&self) -> u64 {
        self.inner.lock().generation
    }

    /// Opens `path` with `O_DIRECT` outside the cache lock and inserts the
    /// handle only if no invalidation happened while the open was in flight.
    fn open_and_cache(&self, path: &Path) -> io::Result<Arc<File>> {
        let generation = {
            let mut state = self.inner.lock();
            if let Some(handle) = state.entries.get(path) {
                return Ok(handle.clone());
            }
            state.generation
        };
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECT)
            .open(path)?;
        let handle = Arc::new(file);
        self.insert_if_generation(path, generation, handle.clone());
        Ok(handle)
    }

    fn insert_if_generation(&self, path: &Path, generation: u64, handle: Arc<File>) {
        let mut state = self.inner.lock();
        if state.generation == generation {
            state.entries.push(path.to_path_buf(), handle);
        }
    }

    fn invalidate(&self, path: &Path) {
        let mut state = self.inner.lock();
        state.entries.pop(path);
        state.generation = state.generation.wrapping_add(1);
    }
}

enum ReadTarget {
    Cached(Arc<File>),
    Open(PathBuf),
}

type ReadCompletion = oneshot::Sender<io::Result<(u32, Arc<File>, AlignedBuffer)>>;

struct ReadJob {
    target: ReadTarget,
    buffer: AlignedBuffer,
    offset: u64,
    buf_offset: usize,
    len: u32,
    completion: ReadCompletion,
}

struct PendingRead {
    fd: Arc<File>,
    buffer: AlignedBuffer,
    completion: ReadCompletion,
}

struct Reactor {
    queue: Mutex<VecDeque<ReadJob>>,
    wake_fd: Arc<OwnedFd>,
    fd_cache: FdCache,
    parked: AtomicBool,
    shutdown: AtomicBool,
    batch_size: usize,
}

impl Reactor {
    fn new(batch_size: usize, fd_cache: FdCache) -> io::Result<Self> {
        // SAFETY: eventfd has no pointer arguments and returns an owned fd.
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` is a new owned file descriptor.
        let wake_fd = Arc::new(unsafe { OwnedFd::from_raw_fd(fd) });
        Ok(Self {
            queue: Mutex::new(VecDeque::new()),
            wake_fd,
            fd_cache,
            parked: AtomicBool::new(false),
            shutdown: AtomicBool::new(false),
            batch_size,
        })
    }

    fn submit(&self, job: ReadJob) -> io::Result<()> {
        let queue_len = {
            let mut queue = self.queue.lock();
            queue.push_back(job);
            queue.len()
        };
        if self.parked.swap(false, Ordering::SeqCst)
            || queue_len.is_multiple_of(WAKE_BATCH_WATERMARK)
        {
            self.wake()?;
        }
        Ok(())
    }

    fn wake(&self) -> io::Result<()> {
        let value: u64 = 1;
        loop {
            // SAFETY: The pointer is valid for the size of one u64 and the fd
            // is open for the lifetime of the reactor.
            let result = unsafe {
                libc::write(
                    self.wake_fd.as_raw_fd(),
                    (&value as *const u64).cast(),
                    size_of::<u64>(),
                )
            };
            if result >= 0 {
                return Ok(());
            }
            let err = io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::EINTR) => continue,
                // A saturated counter is already readable, so the reactor
                // wakes without another write.
                Some(libc::EAGAIN) => return Ok(()),
                _ => return Err(err),
            }
        }
    }

    fn clear_wake(&self) -> io::Result<()> {
        let mut value: u64 = 0;
        loop {
            // SAFETY: The pointer is valid for the size of one u64 and the fd
            // is open for the lifetime of the reactor.
            let result = unsafe {
                libc::read(
                    self.wake_fd.as_raw_fd(),
                    (&mut value as *mut u64).cast(),
                    size_of::<u64>(),
                )
            };
            if result >= 0 {
                return Ok(());
            }
            let err = io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(libc::EAGAIN) => return Ok(()),
                _ => return Err(err),
            }
        }
    }

    fn run(self: Arc<Self>, mut ring: IoUring) {
        let mut pending: HashMap<u64, PendingRead> = HashMap::new();
        let mut next_id: u64 = 1;
        let mut wake_armed = false;

        loop {
            let mut woke = false;
            {
                for cqe in ring.completion() {
                    let user_data = cqe.user_data();
                    let result = cqe.result();
                    if user_data == WAKE_USER_DATA {
                        woke = true;
                        if result < 0 && !self.shutdown.load(Ordering::Acquire) {
                            log::warn!("io_uring eventfd poll completed with error {}", -result);
                        }
                        continue;
                    }
                    let Some(job) = pending.remove(&user_data) else {
                        continue;
                    };
                    if result >= 0 {
                        match u32::try_from(result) {
                            Ok(bytes_read) => {
                                let _ = job.completion.send(Ok((bytes_read, job.fd, job.buffer)));
                            }
                            Err(_) => {
                                let _ = job.completion.send(Err(io::Error::other(
                                    "io_uring returned an invalid read length",
                                )));
                            }
                        }
                    } else {
                        let _ = job
                            .completion
                            .send(Err(io::Error::from_raw_os_error(-result)));
                    }
                }
            }

            if woke {
                wake_armed = false;
                if let Err(err) = self.clear_wake() {
                    log::warn!("failed to clear io_uring wake eventfd: {err}");
                }
            }

            let shutting_down = self.shutdown.load(Ordering::Acquire);
            if shutting_down {
                let jobs: Vec<ReadJob> = {
                    let mut queue = self.queue.lock();
                    queue.drain(..).collect()
                };
                for job in jobs {
                    let _ = job.completion.send(Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "io_uring reactor is shutting down",
                    )));
                }
                if pending.is_empty() {
                    break;
                }
            } else {
                let mut submission = ring.submission();
                let available = submission.capacity().saturating_sub(submission.len());
                let take = available.min(self.batch_size);
                let batch: Vec<ReadJob> = {
                    let mut queue = self.queue.lock();
                    let count = queue.len().min(take);
                    queue.drain(..count).collect()
                };
                for job in batch {
                    let ReadJob {
                        target,
                        mut buffer,
                        offset,
                        buf_offset,
                        len,
                        completion,
                    } = job;
                    let fd = match target {
                        ReadTarget::Cached(fd) => fd,
                        ReadTarget::Open(path) => match self.fd_cache.open_and_cache(&path) {
                            Ok(fd) => fd,
                            Err(err) => {
                                let _ = completion.send(Err(err));
                                continue;
                            }
                        },
                    };
                    let id = next_id;
                    next_id = next_id.wrapping_add(1);
                    if next_id == WAKE_USER_DATA {
                        next_id = next_id.wrapping_add(1);
                    }
                    let buffer_ptr = buffer.as_mut_ptr_at(buf_offset);
                    let sqe = opcode::Read::new(types::Fd(fd.as_raw_fd()), buffer_ptr, len)
                        .offset(offset)
                        .build()
                        .user_data(id);
                    pending.insert(
                        id,
                        PendingRead {
                            fd,
                            buffer,
                            completion,
                        },
                    );
                    // SAFETY: The buffer and fd are owned by `pending` until
                    // the matching completion removes them.
                    if let Err(err) = unsafe { submission.push(&sqe) } {
                        if let Some(job) = pending.remove(&id) {
                            let _ = job.completion.send(Err(io::Error::other(format!(
                                "failed to submit io_uring read: {err}"
                            ))));
                        }
                    }
                }
                if !wake_armed && !submission.is_full() {
                    let sqe = opcode::PollAdd::new(
                        types::Fd(self.wake_fd.as_raw_fd()),
                        libc::POLLIN as u32,
                    )
                    .build()
                    .user_data(WAKE_USER_DATA);
                    // SAFETY: No buffer is referenced by a poll request, and the
                    // eventfd remains open while the reactor runs.
                    if unsafe { submission.push(&sqe) }.is_ok() {
                        wake_armed = true;
                    }
                }
            }

            let parked = !shutting_down && pending.len() < EAGER_WAKE_INFLIGHT;
            if parked {
                self.parked.store(true, Ordering::SeqCst);
                if !self.queue.lock().is_empty() {
                    self.parked.store(false, Ordering::SeqCst);
                    if let Err(err) = ring.submit() {
                        log::warn!("io_uring submit failed while flushing queued reads: {err}");
                    }
                    continue;
                }
            }
            let submit_result = ring.submit_and_wait(1);
            if parked {
                self.parked.store(false, Ordering::SeqCst);
            }
            match submit_result {
                Ok(_) => {}
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => {
                    log::warn!("io_uring submit_and_wait failed: {err}");
                    if pending.is_empty() && self.queue.lock().is_empty() {
                        self.shutdown.store(true, Ordering::Release);
                        break;
                    }
                }
            }
        }
    }
}

struct UringInner {
    std_vfs: StdVfs,
    fd_cache: FdCache,
    reactors: Vec<Arc<Reactor>>,
    threads: Vec<JoinHandle<()>>,
    next_shard: AtomicUsize,
    ring_entries: u32,
}

impl Drop for UringInner {
    fn drop(&mut self) {
        for reactor in &self.reactors {
            reactor.shutdown.store(true, Ordering::Release);
            let _ = reactor.wake();
        }
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

/// A Linux VFS that reads file ranges through `io_uring` with `O_DIRECT`.
///
/// Clones share the file descriptor cache, reactor threads, and rings.
/// Non-range operations delegate to [`StdVfs`]. Range reads align to
/// [`DIRECT_ALIGNMENT`] internally, so callers can use any byte range.
///
/// Local files must be on a filesystem that supports `O_DIRECT`, such as ext4
/// or xfs on local storage. `remove` and `rename` evict cached descriptors so
/// removed files release their disk space.
pub struct UringDirectVfs {
    inner: Arc<UringInner>,
}

impl Clone for UringDirectVfs {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl fmt::Debug for UringDirectVfs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UringDirectVfs")
            .field("reactor_shards", &self.inner.reactors.len())
            .field("ring_entries", &self.inner.ring_entries)
            .field("fd_cache", &self.inner.fd_cache)
            .finish_non_exhaustive()
    }
}

impl UringDirectVfs {
    /// Creates a direct-I/O VFS backed by `io_uring` reactors.
    pub fn new(options: UringDirectVfsOptions) -> io::Result<Self> {
        if options.ring_entries == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "ring_entries must be greater than zero",
            ));
        }
        if options.reactor_shards == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "reactor_shards must be greater than zero",
            ));
        }
        if options.max_open_fds == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_open_fds must be greater than zero",
            ));
        }

        let std_vfs = StdVfs::new().with_max_open_file_handles(options.max_open_fds);
        let fd_cache = FdCache::new(options.max_open_fds);
        let mut reactors = Vec::with_capacity(options.reactor_shards);
        let mut threads = Vec::with_capacity(options.reactor_shards);

        for shard in 0..options.reactor_shards {
            let reactor = match Reactor::new(options.ring_entries as usize, fd_cache.clone()) {
                Ok(reactor) => Arc::new(reactor),
                Err(err) => {
                    stop_reactors(&reactors, threads);
                    return Err(err);
                }
            };
            let ring = match IoUring::new(options.ring_entries) {
                Ok(ring) => ring,
                Err(err) => {
                    stop_reactors(&reactors, threads);
                    return Err(err);
                }
            };
            let reactor_thread = Arc::clone(&reactor);
            let thread = match spawn_reactor_thread(shard, reactor_thread, ring) {
                Ok(thread) => thread,
                Err(err) => {
                    stop_reactors(&reactors, threads);
                    return Err(err);
                }
            };
            reactors.push(reactor);
            threads.push(thread);
        }

        Ok(Self {
            inner: Arc::new(UringInner {
                std_vfs,
                fd_cache,
                reactors,
                threads,
                next_shard: AtomicUsize::new(0),
                ring_entries: options.ring_entries,
            }),
        })
    }

    async fn read_range(&self, path: &Path, range: Range<u64>) -> io::Result<Bytes> {
        if range.start >= range.end {
            return self.inner.std_vfs.read_range(path, range).await;
        }
        match self.read_range_direct(path, &range).await {
            Err(err) if is_direct_io_unsupported(&err) => {
                self.inner.std_vfs.read_range(path, range).await
            }
            result => result,
        }
    }

    async fn read_range_direct(&self, path: &Path, range: &Range<u64>) -> io::Result<Bytes> {
        let align = DIRECT_ALIGNMENT as u64;
        let aligned_start = range.start & !(align - 1);
        let aligned_end = range
            .end
            .checked_add(align - 1)
            .map(|end| end & !(align - 1))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range is too large"))?;
        let aligned_len = usize::try_from(aligned_end - aligned_start)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "range is too large"))?;
        let needed_start = usize::try_from(range.start - aligned_start)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "range is too large"))?;
        let needed_end = usize::try_from(range.end - aligned_start)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "range is too large"))?;
        let mut buffer = AlignedBuffer::new(aligned_len)?;
        let mut total_read = 0usize;
        let mut fd = self.inner.fd_cache.get_cached(path);

        loop {
            let remaining = aligned_len - total_read;
            let len = u32::try_from(remaining)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "range is too large"))?;
            let target = match fd.take() {
                Some(fd) => ReadTarget::Cached(fd),
                None => ReadTarget::Open(path.to_path_buf()),
            };
            let (completion, receiver) = oneshot::channel();
            let job = ReadJob {
                target,
                buffer,
                offset: aligned_start + total_read as u64,
                buf_offset: total_read,
                len,
                completion,
            };
            let shard =
                self.inner.next_shard.fetch_add(1, Ordering::Relaxed) % self.inner.reactors.len();
            self.inner.reactors[shard].submit(job)?;

            let (bytes_read, returned_fd, returned_buffer) = receiver.await.map_err(|_| {
                io::Error::new(io::ErrorKind::BrokenPipe, "io_uring reactor stopped")
            })??;
            fd = Some(returned_fd);
            buffer = returned_buffer;
            let bytes_read = bytes_read as usize;
            if bytes_read > remaining {
                return Err(io::Error::other(
                    "io_uring read returned more bytes than requested",
                ));
            }
            total_read += bytes_read;
            match read_progress(bytes_read, total_read, needed_end) {
                ReadProgress::Done => {
                    buffer.set_len(total_read);
                    let bytes = Bytes::from_owner(buffer);
                    return Ok(bytes.slice(needed_start..needed_end));
                }
                ReadProgress::Continue => {}
                ReadProgress::UnexpectedEof => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "failed to fill whole buffer",
                    ));
                }
            }
        }
    }
}

enum ReadProgress {
    Done,
    Continue,
    UnexpectedEof,
}

fn read_progress(bytes_read: usize, total_read: usize, needed_end: usize) -> ReadProgress {
    if total_read >= needed_end {
        ReadProgress::Done
    } else if bytes_read == 0 || !bytes_read.is_multiple_of(DIRECT_ALIGNMENT) {
        ReadProgress::UnexpectedEof
    } else {
        ReadProgress::Continue
    }
}

fn is_direct_io_unsupported(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(libc::EINVAL) | Some(libc::EOPNOTSUPP)
    )
}

fn stop_reactors(reactors: &[Arc<Reactor>], threads: Vec<JoinHandle<()>>) {
    for reactor in reactors {
        reactor.shutdown.store(true, Ordering::Release);
        let _ = reactor.wake();
    }
    for thread in threads {
        let _ = thread.join();
    }
}

#[allow(clippy::disallowed_types, clippy::disallowed_methods)]
fn spawn_reactor_thread(
    shard: usize,
    reactor: Arc<Reactor>,
    ring: IoUring,
) -> io::Result<JoinHandle<()>> {
    std::thread::Builder::new()
        .name(format!("slatedb-uring-{shard}"))
        .spawn(move || reactor.run(ring))
}

#[async_trait]
impl Vfs for UringDirectVfs {
    async fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.std_vfs.create_dir_all(path).await
    }

    async fn lock(&self, path: &Path) -> io::Result<Box<dyn VfsLock>> {
        self.inner.std_vfs.lock(path).await
    }

    async fn list(&self, dir: &Path) -> io::Result<Vec<VfsEntry>> {
        self.inner.std_vfs.list(dir).await
    }

    async fn read_range(&self, path: &Path, range: Range<u64>) -> io::Result<Bytes> {
        UringDirectVfs::read_range(self, path, range).await
    }

    async fn read(&self, path: &Path) -> io::Result<Bytes> {
        self.inner.std_vfs.read(path).await
    }

    async fn create(&self, path: &Path) -> io::Result<Box<dyn VfsWriter>> {
        let writer = self.inner.std_vfs.create(path).await?;
        Ok(Box::new(UringDirectWriter {
            inner: writer,
            path: path.to_path_buf(),
            fd_cache: self.inner.fd_cache.clone(),
        }))
    }

    async fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.fd_cache.invalidate(from);
        self.inner.fd_cache.invalidate(to);
        let result = self.inner.std_vfs.rename(from, to).await;
        self.inner.fd_cache.invalidate(from);
        self.inner.fd_cache.invalidate(to);
        result
    }

    async fn remove(&self, path: &Path) -> io::Result<()> {
        self.inner.fd_cache.invalidate(path);
        let result = self.inner.std_vfs.remove(path).await;
        self.inner.fd_cache.invalidate(path);
        result
    }

    async fn warm(&self, path: &Path) -> io::Result<bool> {
        if self.inner.fd_cache.len() >= self.inner.fd_cache.capacity() {
            return Ok(false);
        }
        if self.inner.fd_cache.get_cached(path).is_some() {
            return Ok(true);
        }
        let fd_cache = self.inner.fd_cache.clone();
        let owned_path = path.to_path_buf();
        #[allow(clippy::disallowed_methods)]
        let result =
            tokio::task::spawn_blocking(move || fd_cache.open_and_cache(&owned_path)).await;
        match result.map_err(io::Error::other)? {
            Ok(_) => Ok(true),
            Err(err) if err.kind() == io::ErrorKind::NotFound || is_direct_io_unsupported(&err) => {
                Ok(true)
            }
            Err(err) => Err(err),
        }
    }
}

#[derive(Debug)]
struct UringDirectWriter {
    inner: Box<dyn VfsWriter>,
    path: PathBuf,
    fd_cache: FdCache,
}

#[async_trait]
impl VfsWriter for UringDirectWriter {
    async fn write(&mut self, bytes: Bytes) -> io::Result<()> {
        self.inner.write(bytes).await
    }

    async fn finish(&mut self) -> io::Result<()> {
        self.inner.finish().await?;
        self.fd_cache.invalidate(&self.path);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_vfs() -> UringDirectVfs {
        UringDirectVfs::new(UringDirectVfsOptions {
            ring_entries: 32,
            reactor_shards: 2,
            max_open_fds: 4,
        })
        .unwrap()
    }

    #[test]
    fn aligned_buffer_is_aligned_and_rounded_up() {
        let mut buffer = AlignedBuffer::new(10).unwrap();
        assert_eq!(buffer.capacity(), DIRECT_ALIGNMENT);
        assert_eq!(buffer.as_mut_ptr() as usize % DIRECT_ALIGNMENT, 0);
        assert_eq!(buffer.len(), 0);
        assert!(buffer.is_empty());
        buffer.set_len(10);
        assert_eq!(buffer.as_ref().len(), 10);
        assert_eq!(buffer.len(), 10);
    }

    fn direct_io_supported(dir: &Path) -> bool {
        let probe = dir.join(".direct_probe");
        if std::fs::write(&probe, b"probe").is_err() {
            return false;
        }
        let supported = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECT)
            .open(&probe)
            .is_ok();
        let _ = std::fs::remove_file(&probe);
        supported
    }

    #[tokio::test]
    async fn should_open_files_with_direct_io() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("direct.obj");
        std::fs::write(&path, b"direct").unwrap();
        let vfs = test_vfs();
        match vfs.inner.fd_cache.open_and_cache(&path) {
            Ok(handle) => {
                // SAFETY: `handle` owns a valid file descriptor.
                let flags = unsafe { libc::fcntl(handle.as_raw_fd(), libc::F_GETFL) };
                assert_ne!(flags & libc::O_DIRECT, 0);
            }
            Err(err) => assert!(
                is_direct_io_unsupported(&err),
                "unexpected direct-I/O open error: {err}"
            ),
        }
        assert_eq!(vfs.read_range(&path, 0..6).await.unwrap(), "direct");
    }

    #[tokio::test]
    async fn should_reuse_cached_direct_fds_across_reads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reuse.obj");
        std::fs::write(&path, b"reused").unwrap();
        if !direct_io_supported(dir.path()) {
            let vfs = test_vfs();
            assert_eq!(vfs.read_range(&path, 0..6).await.unwrap(), "reused");
            return;
        }
        let vfs = test_vfs();
        assert!(vfs.inner.fd_cache.get_cached(&path).is_none());
        assert_eq!(vfs.read_range(&path, 0..6).await.unwrap(), "reused");
        let first = vfs
            .inner
            .fd_cache
            .get_cached(&path)
            .expect("reactor must populate FdCache after opening");
        let first_fd = first.as_raw_fd();
        assert_eq!(vfs.read_range(&path, 0..6).await.unwrap(), "reused");
        let second = vfs.inner.fd_cache.get_cached(&path).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(second.as_raw_fd(), first_fd);
    }

    #[test]
    fn should_not_cache_handle_opened_across_invalidation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("race.obj");
        std::fs::write(&path, b"race").unwrap();
        let cache = FdCache::new(4);
        let generation = cache.current_generation();
        let handle = Arc::new(File::open(&path).unwrap());
        cache.invalidate(&path);
        cache.insert_if_generation(&path, generation, handle.clone());
        assert!(cache.get_cached(&path).is_none());
        let generation = cache.current_generation();
        cache.insert_if_generation(&path, generation, handle);
        assert!(cache.get_cached(&path).is_some());
    }

    #[test]
    fn read_progress_allows_only_aligned_short_reads() {
        assert!(matches!(
            read_progress(DIRECT_ALIGNMENT, DIRECT_ALIGNMENT, DIRECT_ALIGNMENT * 2),
            ReadProgress::Continue
        ));
        assert!(matches!(
            read_progress(100, 100, DIRECT_ALIGNMENT * 2),
            ReadProgress::UnexpectedEof
        ));
        assert!(matches!(
            read_progress(0, DIRECT_ALIGNMENT, DIRECT_ALIGNMENT * 2),
            ReadProgress::UnexpectedEof
        ));
        assert!(matches!(
            read_progress(DIRECT_ALIGNMENT, DIRECT_ALIGNMENT * 2, DIRECT_ALIGNMENT * 2),
            ReadProgress::Done
        ));
        assert!(matches!(
            read_progress(DIRECT_ALIGNMENT * 2, DIRECT_ALIGNMENT * 2, 5000),
            ReadProgress::Done
        ));
    }

    #[tokio::test]
    async fn should_read_large_multi_mb_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large.obj");
        let len = 8 * 1024 * 1024 + 123;
        let data: Vec<u8> = (0..len).map(|index| (index % 251) as u8).collect();
        std::fs::write(&path, &data).unwrap();
        let vfs = UringDirectVfs::new(UringDirectVfsOptions {
            ring_entries: 8,
            reactor_shards: 1,
            max_open_fds: 4,
        })
        .unwrap();
        for range in [
            0..len as u64,
            123..(len as u64 - 77),
            2 * 1024 * 1024..5 * 1024 * 1024 + 13,
        ] {
            let bytes = vfs.read_range(&path, range.clone()).await.unwrap();
            assert_eq!(
                bytes.as_ref(),
                &data[range.start as usize..range.end as usize]
            );
        }
    }

    #[tokio::test]
    async fn should_fall_back_to_std_vfs_when_direct_io_is_unavailable() {
        let expected = std::fs::read("/proc/version").unwrap();
        let vfs = test_vfs();
        let bytes = vfs
            .read_range(Path::new("/proc/version"), 0..5)
            .await
            .unwrap();
        assert_eq!(bytes.as_ref(), &expected[..5]);
    }

    #[test]
    fn rejects_invalid_options() {
        let invalid = |options: UringDirectVfsOptions| {
            UringDirectVfs::new(options).err().map(|err| err.kind())
        };
        assert_eq!(
            invalid(UringDirectVfsOptions {
                ring_entries: 0,
                ..Default::default()
            }),
            Some(io::ErrorKind::InvalidInput)
        );
        assert_eq!(
            invalid(UringDirectVfsOptions {
                reactor_shards: 0,
                ..Default::default()
            }),
            Some(io::ErrorKind::InvalidInput)
        );
        assert_eq!(
            invalid(UringDirectVfsOptions {
                max_open_fds: 0,
                ..Default::default()
            }),
            Some(io::ErrorKind::InvalidInput)
        );
    }

    #[tokio::test]
    async fn should_read_unaligned_ranges_byte_for_byte() {
        let dir = tempfile::tempdir().unwrap();
        let vfs = test_vfs();
        let path = dir.path().join("object.obj");
        let data: Vec<u8> = (0..10_000).map(|index| (index % 251) as u8).collect();
        let mut writer = vfs.create(&path).await.unwrap();
        writer
            .write(Bytes::copy_from_slice(&data[..5_000]))
            .await
            .unwrap();
        writer
            .write(Bytes::copy_from_slice(&data[5_000..]))
            .await
            .unwrap();
        writer.finish().await.unwrap();

        for range in [
            0..10,
            1..2,
            4090..4105,
            4095..4096,
            4096..8192,
            8190..8200,
            9990..10_000,
            0..10_000,
            5..5,
        ] {
            let bytes = vfs.read_range(&path, range.clone()).await.unwrap();
            assert_eq!(
                bytes.as_ref(),
                &data[range.start as usize..range.end as usize],
                "range {range:?} mismatch"
            );
        }

        let err = vfs.read_range(&path, 9_990..10_001).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        let err = vfs.read_range(&path, 10_000..10_001).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        let err = vfs.read_range(&path, 10_001..10_010).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        let err = vfs
            .read_range(&dir.path().join("missing"), 0..1)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn should_read_files_smaller_than_alignment() {
        let dir = tempfile::tempdir().unwrap();
        let vfs = test_vfs();
        let path = dir.path().join("small.meta");
        std::fs::write(&path, b"small").unwrap();

        for range in [0..5, 1..4, 0..1, 4..5] {
            let bytes = vfs.read_range(&path, range.clone()).await.unwrap();
            assert_eq!(
                bytes.as_ref(),
                &b"small"[range.start as usize..range.end as usize]
            );
        }
        let err = vfs.read_range(&path, 0..6).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn should_read_ranges_concurrently_through_shared_cache() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("concurrent.obj");
        let data: Vec<u8> = (0..9000).map(|index| (index * 7 % 251) as u8).collect();
        std::fs::write(&path, &data).unwrap();
        let vfs = test_vfs();

        let mut tasks = tokio::task::JoinSet::new();
        for offset in 0..8u64 {
            let vfs = vfs.clone();
            let path = path.clone();
            let data = data.clone();
            tasks.spawn(async move {
                for iteration in 0..100u64 {
                    let start = (offset * 113 + iteration * 17) % 8990;
                    let end = start + 10;
                    let bytes = vfs.read_range(&path, start..end).await.unwrap();
                    assert_eq!(bytes.as_ref(), &data[start as usize..end as usize]);
                }
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    }

    #[tokio::test]
    async fn should_evict_cached_descriptors_on_remove_and_rename() {
        let dir = tempfile::tempdir().unwrap();
        let vfs = test_vfs();
        let (a, b) = (dir.path().join("a"), dir.path().join("b"));
        for (path, contents) in [(&a, "new"), (&b, "old")] {
            let mut writer = vfs.create(path).await.unwrap();
            writer.write(Bytes::from(contents)).await.unwrap();
            writer.finish().await.unwrap();
        }

        assert_eq!(vfs.read_range(&a, 0..3).await.unwrap(), "new");
        assert_eq!(vfs.read_range(&b, 0..3).await.unwrap(), "old");
        let reader = vfs.clone();

        vfs.rename(&a, &b).await.unwrap();
        assert_eq!(reader.read_range(&b, 0..3).await.unwrap(), "new");
        assert_eq!(
            reader.read_range(&a, 0..1).await.unwrap_err().kind(),
            io::ErrorKind::NotFound
        );

        let mut writer = vfs.create(&a).await.unwrap();
        writer.write(Bytes::from_static(b"fresh")).await.unwrap();
        writer.finish().await.unwrap();
        assert_eq!(reader.read_range(&a, 0..5).await.unwrap(), "fresh");

        vfs.remove(&b).await.unwrap();
        assert_eq!(
            reader.read_range(&b, 0..1).await.unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        vfs.remove(&a).await.unwrap();
        assert_eq!(vfs.inner.fd_cache.len(), 0);
    }

    #[tokio::test]
    async fn should_warm_files_until_the_handle_cache_is_full() {
        let dir = tempfile::tempdir().unwrap();
        if !direct_io_supported(dir.path()) {
            return;
        }
        let vfs = UringDirectVfs::new(UringDirectVfsOptions {
            ring_entries: 32,
            reactor_shards: 1,
            max_open_fds: 2,
        })
        .unwrap();
        let paths = ["a", "b", "c"].map(|name| {
            let path = dir.path().join(name);
            std::fs::write(&path, name).unwrap();
            path
        });
        assert!(vfs.warm(&dir.path().join("missing")).await.unwrap());
        assert!(vfs.warm(&paths[0]).await.unwrap());
        assert!(vfs.warm(&paths[1]).await.unwrap());
        assert!(!vfs.warm(&paths[2]).await.unwrap());
        assert_eq!(vfs.inner.fd_cache.len(), 2);
        assert_eq!(vfs.read_range(&paths[2], 0..1).await.unwrap(), "c");
    }
}
