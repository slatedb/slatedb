//! A Linux `io_uring` VFS with direct I/O for local range reads.
//!
//! [`UringDirectVfs`] serves [`Vfs::read_range`] and [`Vfs::read`] through
//! `io_uring` and opens files with `O_DIRECT`. It aligns every request to
//! [`DIRECT_ALIGNMENT`] bytes and slices the result back to the requested range,
//! so callers can pass any offset, including unaligned SST metadata near the end
//! of a file.
//!
//! Non-range operations delegate to [`StdVfs`]. A `FdCache` keeps open
//! `O_DIRECT` file descriptors, and `remove` and `rename` evict cached handles
//! so deleted files release their inodes.
//!
//! The VFS fails fast when the filesystem does not support `O_DIRECT` or
//! `io_uring`. It does not fall back to buffered I/O. Callers that need a
//! fallback must select [`StdVfs`] themselves.
//!
//! This module does not implement mirror policy, retries, or caching of file
//! contents. It is built only on Linux with the `io_uring` feature.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::size_of;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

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
const DEFAULT_MAX_OPEN_FDS_FALLBACK: usize = 256;
const MAX_DEFAULT_OPEN_FDS: usize = 512;
const WAKE_USER_DATA: u64 = 0;
const CANCEL_USER_DATA: u64 = u64::MAX;
const EAGER_WAKE_INFLIGHT: usize = 4;
const WAKE_BATCH_WATERMARK: usize = 8;
const MAX_READ_EINTR_RETRIES: u8 = 16;
const CLEANUP_MAX_ROUNDS: usize = 64;
const CLEANUP_SLEEP: Duration = Duration::from_micros(100);
const POOL_MAX_CLASS: usize = 64 * 1024;
const POOL_MAX_FREE_BYTES: usize = 4 * 1024 * 1024;
const POOL_SIZE_CLASSES: usize = 5;

#[derive(Clone, Copy)]
struct RawChunk {
    ptr: NonNull<u8>,
    cap: usize,
}

// SAFETY: The raw mapping is owned by the chunk and released by munmap or by
// the pool under its mutex.
unsafe impl Send for RawChunk {}
unsafe impl Sync for RawChunk {}

struct BufferPool {
    state: Mutex<PoolState>,
}

struct PoolState {
    classes: [Vec<RawChunk>; POOL_SIZE_CLASSES],
    free_bytes: usize,
}

impl BufferPool {
    fn new() -> Self {
        Self {
            state: Mutex::new(PoolState {
                classes: std::array::from_fn(|_| Vec::new()),
                free_bytes: 0,
            }),
        }
    }

    fn take(&self, cap: usize) -> Option<RawChunk> {
        let index = pool_class_index(cap)?;
        let mut state = self.state.lock();
        let chunk = state.classes[index].pop()?;
        state.free_bytes = state.free_bytes.saturating_sub(chunk.cap);
        Some(chunk)
    }

    fn put(&self, chunk: RawChunk) -> bool {
        let Some(index) = pool_class_index(chunk.cap) else {
            return false;
        };
        let mut state = self.state.lock();
        if state.free_bytes + chunk.cap > POOL_MAX_FREE_BYTES {
            return false;
        }
        state.free_bytes += chunk.cap;
        state.classes[index].push(chunk);
        true
    }
}

impl Drop for BufferPool {
    fn drop(&mut self) {
        let state = self.state.get_mut();
        for class in &mut state.classes {
            for chunk in class.drain(..) {
                free_mapping(chunk.ptr, chunk.cap);
            }
        }
    }
}

fn pool_class_index(cap: usize) -> Option<usize> {
    if !(DIRECT_ALIGNMENT..=POOL_MAX_CLASS).contains(&cap) || !cap.is_power_of_two() {
        return None;
    }
    Some((cap / DIRECT_ALIGNMENT).trailing_zeros() as usize)
}

fn alloc_mapping(cap: usize) -> io::Result<NonNull<u8>> {
    debug_assert!(cap > 0);
    // SAFETY: The arguments form an anonymous private mapping with no pointer
    // inputs. The returned pointer is checked against MAP_FAILED.
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            cap,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    if ptr == libc::MAP_FAILED {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `ptr` is a valid mapping of `cap` bytes. MADV_DONTFORK keeps
    // forked children from marking DMA pages copy-on-write.
    if unsafe { libc::madvise(ptr, cap, libc::MADV_DONTFORK) } != 0 {
        let err = io::Error::last_os_error();
        // SAFETY: `ptr` is the base of the mapping above.
        unsafe {
            libc::munmap(ptr, cap);
        }
        return Err(err);
    }
    match NonNull::new(ptr.cast::<u8>()) {
        Some(ptr) => Ok(ptr),
        None => {
            // SAFETY: `ptr` is non-null because MAP_FAILED was handled, so this
            // branch only guards against an unexpected null mapping.
            unsafe {
                libc::munmap(ptr, cap);
            }
            Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "failed to allocate aligned buffer",
            ))
        }
    }
}

fn free_mapping(ptr: NonNull<u8>, cap: usize) {
    if cap > 0 {
        // SAFETY: `ptr` was returned by `alloc_mapping` with this capacity.
        unsafe {
            libc::munmap(ptr.as_ptr().cast(), cap);
        }
    }
}

/// A page-aligned buffer for direct I/O.
///
/// The mapping is anonymous and marked `MADV_DONTFORK`. Its capacity is a
/// multiple of [`DIRECT_ALIGNMENT`]. Small buffers use a bounded pool.
struct AlignedBuffer {
    ptr: NonNull<u8>,
    cap: usize,
    len: usize,
    pool: Option<Weak<BufferPool>>,
}

// SAFETY: The allocation is owned by this value and is not mutated through
// shared references. The pool is synchronized.
unsafe impl Send for AlignedBuffer {}
unsafe impl Sync for AlignedBuffer {}

impl AlignedBuffer {
    #[cfg(test)]
    fn new(len: usize) -> io::Result<Self> {
        Self::allocate(len, None)
    }

    fn new_pooled(len: usize, pool: &Arc<BufferPool>) -> io::Result<Self> {
        Self::allocate(len, Some(pool))
    }

    fn allocate(len: usize, pool: Option<&Arc<BufferPool>>) -> io::Result<Self> {
        let rounded = if len == 0 {
            0
        } else {
            len.checked_next_multiple_of(DIRECT_ALIGNMENT)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "buffer is too large"))?
        };
        if rounded == 0 {
            return Ok(Self {
                ptr: NonNull::dangling(),
                cap: 0,
                len: 0,
                pool: None,
            });
        }
        let cap = if rounded <= POOL_MAX_CLASS {
            rounded.next_power_of_two()
        } else {
            rounded
        };
        if let Some(pool) = pool {
            if cap <= POOL_MAX_CLASS {
                if let Some(chunk) = pool.take(cap) {
                    return Ok(Self {
                        ptr: chunk.ptr,
                        cap: chunk.cap,
                        len: 0,
                        pool: Some(Arc::downgrade(pool)),
                    });
                }
                let ptr = alloc_mapping(cap)?;
                return Ok(Self {
                    ptr,
                    cap,
                    len: 0,
                    pool: Some(Arc::downgrade(pool)),
                });
            }
        }
        let ptr = alloc_mapping(cap)?;
        Ok(Self {
            ptr,
            cap,
            len: 0,
            pool: None,
        })
    }

    #[cfg(test)]
    fn capacity(&self) -> usize {
        self.cap
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.len
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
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

    /// Drops the hint to the pool without unmapping the pages.
    fn leak(self) {
        let mut this = std::mem::ManuallyDrop::new(self);
        let _ = this.pool.take();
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
        if self.cap == 0 {
            return;
        }
        if let Some(pool) = self.pool.take().and_then(|pool| pool.upgrade()) {
            if pool.put(RawChunk {
                ptr: self.ptr,
                cap: self.cap,
            }) {
                return;
            }
        }
        free_mapping(self.ptr, self.cap);
    }
}

/// Options for [`UringDirectVfs`].
#[derive(Debug, Clone)]
pub struct UringDirectVfsOptions {
    /// `io_uring` submission queue size per reactor shard. The kernel rounds it
    /// up to a power of two. The completion queue defaults to twice the
    /// submission queue size.
    pub ring_entries: u32,
    /// Number of reactor threads, each with its own `io_uring` ring.
    pub reactor_shards: usize,
    /// Maximum number of cached `O_DIRECT` file descriptors.
    pub max_open_fds: usize,
}

impl Default for UringDirectVfsOptions {
    fn default() -> Self {
        let reactor_shards = DEFAULT_REACTOR_SHARDS;
        Self {
            ring_entries: DEFAULT_RING_ENTRIES,
            reactor_shards,
            max_open_fds: default_max_open_fds(reactor_shards),
        }
    }
}

fn default_max_open_fds(reactor_shards: usize) -> usize {
    let mut rlimit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `rlimit` is a valid writable struct for getrlimit.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rlimit) } != 0 {
        return DEFAULT_MAX_OPEN_FDS_FALLBACK;
    }
    if rlimit.rlim_cur == libc::RLIM_INFINITY {
        return MAX_DEFAULT_OPEN_FDS;
    }
    let fixed = reactor_shards.saturating_mul(2) as u64;
    let soft = rlimit.rlim_cur;
    let available = soft.saturating_sub(fixed);
    (available / 4).clamp(1, MAX_DEFAULT_OPEN_FDS as u64) as usize
}

struct FdCacheState {
    entries: LruCache<PathBuf, Arc<File>>,
    generation: u64,
    #[cfg(test)]
    fail_next_open_emfile: bool,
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
                #[cfg(test)]
                fail_next_open_emfile: false,
            })),
        }
    }

    fn len(&self) -> usize {
        self.inner.lock().entries.len()
    }

    fn capacity(&self) -> usize {
        self.inner.lock().entries.cap().get()
    }

    #[cfg(test)]
    fn current_generation(&self) -> u64 {
        self.inner.lock().generation
    }

    #[cfg(test)]
    fn fail_next_open_with_emfile(&self) {
        self.inner.lock().fail_next_open_emfile = true;
    }

    fn get_cached(&self, path: &Path) -> Option<Arc<File>> {
        let cached = self.inner.lock().entries.get(path).cloned();
        let handle = cached?;
        if is_live_handle(&handle) {
            return Some(handle);
        }
        self.remove_if_stale(path, &handle);
        None
    }

    fn remove_if_stale(&self, path: &Path, stale: &Arc<File>) {
        let mut state = self.inner.lock();
        if state
            .entries
            .peek(path)
            .is_some_and(|current| Arc::ptr_eq(current, stale))
        {
            state.entries.pop(path);
        }
    }

    fn open_direct(path: &Path) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECT)
            .open(path)
    }

    /// Opens `path` with `O_DIRECT` outside the cache lock and inserts the
    /// handle only if no invalidation happened while the open was in flight.
    fn open_and_cache(&self, path: &Path) -> io::Result<Arc<File>> {
        if let Some(handle) = self.get_cached(path) {
            return Ok(handle);
        }
        let generation = self.inner.lock().generation;
        #[cfg(test)]
        let injected_emfile = {
            let mut state = self.inner.lock();
            std::mem::take(&mut state.fail_next_open_emfile)
        };
        #[cfg(test)]
        let first_attempt = if injected_emfile {
            Err(io::Error::from_raw_os_error(libc::EMFILE))
        } else {
            Self::open_direct(path)
        };
        #[cfg(not(test))]
        let first_attempt = Self::open_direct(path);
        match first_attempt {
            Ok(file) => {
                let handle = Arc::new(file);
                self.insert_if_generation(path, generation, handle.clone());
                Ok(handle)
            }
            Err(err) if is_handle_exhaustion(&err) => {
                self.evict_idle();
                let file = Self::open_direct(path)?;
                let handle = Arc::new(file);
                self.insert_if_generation(path, generation, handle.clone());
                Ok(handle)
            }
            Err(err) => Err(err),
        }
    }

    fn evict_idle(&self) {
        let evicted = {
            let mut state = self.inner.lock();
            let idle_keys: Vec<PathBuf> = state
                .entries
                .iter()
                .filter(|(_, handle)| Arc::strong_count(handle) == 1)
                .map(|(path, _)| path.clone())
                .collect();
            let mut evicted = Vec::with_capacity(idle_keys.len());
            for key in idle_keys {
                if let Some(handle) = state.entries.pop(&key) {
                    evicted.push(handle);
                }
            }
            evicted
        };
        drop(evicted);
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

fn is_live_handle(handle: &File) -> bool {
    handle.metadata().is_ok_and(|meta| meta.nlink() > 0)
}

fn is_handle_exhaustion(err: &io::Error) -> bool {
    matches!(err.raw_os_error(), Some(libc::EMFILE) | Some(libc::ENFILE))
}

fn is_direct_io_unsupported(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(libc::EINVAL) | Some(libc::EOPNOTSUPP)
    )
}

fn broken_pipe_error() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "io_uring reactor is closed")
}

type ReadResult = io::Result<(u32, Arc<File>, AlignedBuffer)>;
type ReadCompletion = oneshot::Sender<ReadResult>;

struct ReadJob {
    fd: Arc<File>,
    buffer: AlignedBuffer,
    offset: u64,
    buf_offset: usize,
    len: u32,
    completion: ReadCompletion,
}

struct PendingRead {
    fd: Arc<File>,
    buffer: AlignedBuffer,
    offset: u64,
    buf_offset: usize,
    len: u32,
    completion: Option<ReadCompletion>,
    submitted: bool,
    retries: u8,
}

struct ReactorQueue {
    jobs: VecDeque<ReadJob>,
    closed: bool,
}

struct Reactor {
    queue: Mutex<ReactorQueue>,
    wake_fd: Arc<OwnedFd>,
    parked: AtomicBool,
    batch_size: usize,
}

impl Reactor {
    fn new(batch_size: usize) -> io::Result<Self> {
        // SAFETY: eventfd has no pointer arguments and returns an owned fd.
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` is a new owned file descriptor.
        let wake_fd = Arc::new(unsafe { OwnedFd::from_raw_fd(fd) });
        Ok(Self {
            queue: Mutex::new(ReactorQueue {
                jobs: VecDeque::new(),
                closed: false,
            }),
            wake_fd,
            parked: AtomicBool::new(false),
            batch_size,
        })
    }

    fn submit(&self, job: ReadJob) -> io::Result<()> {
        let queue_len = {
            let mut queue = self.queue.lock();
            if queue.closed {
                return Err(broken_pipe_error());
            }
            queue.jobs.push_back(job);
            queue.jobs.len()
        };
        if self.parked.swap(false, Ordering::SeqCst)
            || queue_len.is_multiple_of(WAKE_BATCH_WATERMARK)
        {
            self.wake()?;
        }
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.queue.lock().closed
    }

    fn has_queued_jobs(&self) -> bool {
        !self.queue.lock().jobs.is_empty()
    }

    fn drain_queued(&self) -> Vec<ReadJob> {
        self.queue.lock().jobs.drain(..).collect()
    }

    fn close(&self) -> Vec<ReadJob> {
        let jobs = {
            let mut queue = self.queue.lock();
            queue.closed = true;
            queue.jobs.drain(..).collect()
        };
        let _ = self.wake();
        jobs
    }

    fn close_and_fail_queued(&self) {
        for job in self.close() {
            fail_read_job(job, broken_pipe_error());
        }
    }

    fn fail_queued_with_raw_os_error(&self, raw: i32) {
        for job in self.drain_queued() {
            fail_read_job(job, io::Error::from_raw_os_error(raw));
        }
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

    fn run(self: Arc<Self>, ring: IoUring) {
        let runner = ReactorRunner::new(self, ring);
        runner.run();
    }
}

fn send_completion(completion: ReadCompletion, result: ReadResult) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _ = completion.send(result);
    }));
}

fn fail_read_job(job: ReadJob, err: io::Error) {
    let ReadJob {
        fd,
        buffer,
        completion,
        ..
    } = job;
    send_completion(completion, Err(err));
    drop(fd);
    drop(buffer);
}

fn fail_pending(mut pending: PendingRead, err: io::Error) {
    if let Some(completion) = pending.completion.take() {
        send_completion(completion, Err(err));
    }
    drop(pending);
}

fn complete_pending(pending: PendingRead, bytes: u32) {
    let PendingRead {
        fd,
        buffer,
        completion,
        ..
    } = pending;
    if let Some(completion) = completion {
        send_completion(completion, Ok((bytes, fd, buffer)));
    } else {
        drop(fd);
        drop(buffer);
    }
}

#[allow(clippy::disallowed_methods)]
fn reactor_sleep() {
    std::thread::sleep(CLEANUP_SLEEP);
}

struct ReactorRunner {
    pending: HashMap<u64, PendingRead>,
    batch: Vec<ReadJob>,
    unsubmitted: Vec<u64>,
    reactor: Arc<Reactor>,
    next_id: u64,
    wake_armed: bool,
    ring: IoUring,
}

impl ReactorRunner {
    fn new(reactor: Arc<Reactor>, ring: IoUring) -> Self {
        Self {
            pending: HashMap::new(),
            batch: Vec::with_capacity(reactor.batch_size),
            unsubmitted: Vec::with_capacity(reactor.batch_size),
            reactor,
            next_id: 1,
            wake_armed: false,
            ring,
        }
    }

    fn next_read_id(&mut self) -> u64 {
        loop {
            let id = self.next_id;
            self.next_id = self.next_id.wrapping_add(1);
            if id != WAKE_USER_DATA && id != CANCEL_USER_DATA {
                return id;
            }
        }
    }

    fn mark_unsubmitted_submitted(&mut self) {
        for id in self.unsubmitted.drain(..) {
            if let Some(pending) = self.pending.get_mut(&id) {
                pending.submitted = true;
            }
        }
    }

    fn run(mut self) {
        loop {
            let woke = self.drain_completions();
            if woke {
                self.wake_armed = false;
                if let Err(err) = self.reactor.clear_wake() {
                    log::warn!("failed to clear io_uring wake eventfd: {err}");
                }
            }
            if self.reactor.is_closed() {
                break;
            }
            self.fill_submission_queue();
            if self.reactor.is_closed() {
                break;
            }
            self.arm_wake_poll();
            let parked = self.pending.len() < EAGER_WAKE_INFLIGHT;
            if parked {
                self.reactor.parked.store(true, Ordering::SeqCst);
                if self.reactor.has_queued_jobs() {
                    self.reactor.parked.store(false, Ordering::SeqCst);
                    self.submit_only();
                    continue;
                }
            }
            let submit_result = self.ring.submit_and_wait(1);
            self.mark_unsubmitted_submitted();
            if parked {
                self.reactor.parked.store(false, Ordering::SeqCst);
            }
            if let Err(err) = submit_result {
                self.handle_submit_error(err);
            }
        }
    }

    fn handle_submit_error(&mut self, err: io::Error) {
        if err.kind() == io::ErrorKind::Interrupted {
            return;
        }
        match err.raw_os_error() {
            Some(libc::EINTR) | Some(libc::EAGAIN) | Some(libc::EBUSY) => {
                std::thread::yield_now();
            }
            Some(libc::ENOMEM) => {
                if self.pending.is_empty() {
                    self.reactor.fail_queued_with_raw_os_error(libc::ENOMEM);
                } else {
                    reactor_sleep();
                }
            }
            _ => {
                log::warn!("io_uring submit_and_wait failed: {err}");
                self.reactor.close_and_fail_queued();
            }
        }
    }

    fn submit_only(&mut self) {
        let result = self.ring.submit();
        self.mark_unsubmitted_submitted();
        if let Err(err) = result {
            self.handle_submit_error(err);
        }
    }

    fn drain_completions(&mut self) -> bool {
        let mut woke = false;
        let mut retries: Vec<(u64, PendingRead)> = Vec::new();
        for cqe in self.ring.completion() {
            let user_data = cqe.user_data();
            let result = cqe.result();
            if user_data == WAKE_USER_DATA {
                woke = true;
                if result < 0 && !self.reactor.is_closed() {
                    log::warn!("io_uring eventfd poll completed with error {}", -result);
                }
                continue;
            }
            if user_data == CANCEL_USER_DATA {
                continue;
            }
            let Some(pending) = self.pending.remove(&user_data) else {
                continue;
            };
            if result == -libc::EINTR
                && pending.retries < MAX_READ_EINTR_RETRIES
                && !self.reactor.is_closed()
            {
                let mut pending = pending;
                pending.retries += 1;
                pending.submitted = false;
                retries.push((user_data, pending));
                continue;
            }
            if result >= 0 {
                match u32::try_from(result) {
                    Ok(bytes_read) => complete_pending(pending, bytes_read),
                    Err(_) => fail_pending(
                        pending,
                        io::Error::other("io_uring returned an invalid read length"),
                    ),
                }
            } else {
                fail_pending(pending, io::Error::from_raw_os_error(-result));
            }
        }
        for (id, mut pending) in retries {
            let buffer_ptr = pending.buffer.as_mut_ptr_at(pending.buf_offset);
            let sqe = opcode::Read::new(types::Fd(pending.fd.as_raw_fd()), buffer_ptr, pending.len)
                .offset(pending.offset)
                .build()
                .user_data(id);
            self.pending.insert(id, pending);
            let push_result = {
                let mut submission = self.ring.submission();
                // SAFETY: The buffer and fd are kept in `pending` until the
                // matching completion removes them.
                unsafe { submission.push(&sqe) }
            };
            if let Err(err) = push_result {
                if let Some(pending) = self.pending.remove(&id) {
                    fail_pending(
                        pending,
                        io::Error::other(format!("failed to resubmit io_uring read: {err}")),
                    );
                }
            } else {
                self.unsubmitted.push(id);
            }
        }
        woke
    }

    fn fill_submission_queue(&mut self) {
        let take = {
            let submission = self.ring.submission();
            let available = submission.capacity().saturating_sub(submission.len());
            available.min(self.reactor.batch_size)
        };
        if take == 0 {
            return;
        }
        let closed = {
            let mut queue = self.reactor.queue.lock();
            if queue.closed {
                true
            } else {
                let count = queue.jobs.len().min(take);
                self.batch.extend(queue.jobs.drain(..count));
                false
            }
        };
        if closed {
            return;
        }
        let mut batch = std::mem::take(&mut self.batch);
        for job in batch.drain(..) {
            self.push_read_job(job);
        }
        self.batch = batch;
    }

    fn push_read_job(&mut self, job: ReadJob) {
        let ReadJob {
            fd,
            mut buffer,
            offset,
            buf_offset,
            len,
            completion,
        } = job;
        let id = self.next_read_id();
        let buffer_ptr = buffer.as_mut_ptr_at(buf_offset);
        let sqe = opcode::Read::new(types::Fd(fd.as_raw_fd()), buffer_ptr, len)
            .offset(offset)
            .build()
            .user_data(id);
        self.pending.insert(
            id,
            PendingRead {
                fd,
                buffer,
                offset,
                buf_offset,
                len,
                completion: Some(completion),
                submitted: false,
                retries: 0,
            },
        );
        let push_result = {
            let mut submission = self.ring.submission();
            // SAFETY: The buffer and fd are owned by `pending` until the
            // matching completion removes them.
            unsafe { submission.push(&sqe) }
        };
        if let Err(err) = push_result {
            if let Some(pending) = self.pending.remove(&id) {
                fail_pending(
                    pending,
                    io::Error::other(format!("failed to submit io_uring read: {err}")),
                );
            }
        } else {
            self.unsubmitted.push(id);
        }
    }

    fn arm_wake_poll(&mut self) {
        if self.wake_armed {
            return;
        }
        let wake_fd = self.reactor.wake_fd.as_raw_fd();
        let pushed = {
            let mut submission = self.ring.submission();
            if submission.is_full() {
                false
            } else {
                let sqe = opcode::PollAdd::new(types::Fd(wake_fd), libc::POLLIN as u32)
                    .build()
                    .user_data(WAKE_USER_DATA);
                // SAFETY: No buffer is referenced by a poll request, and the
                // eventfd remains open while the reactor runs.
                unsafe { submission.push(&sqe) }.is_ok()
            }
        };
        if pushed {
            self.wake_armed = true;
        }
    }

    fn cleanup_pending(&mut self) {
        for job in self.batch.drain(..) {
            fail_read_job(job, broken_pipe_error());
        }
        if self.pending.is_empty() {
            return;
        }
        for pending in self.pending.values_mut() {
            if let Some(completion) = pending.completion.take() {
                send_completion(completion, Err(broken_pipe_error()));
            }
        }
        self.drain_cleanup_completions();
        let all_submitted = self.pending.values().all(|pending| pending.submitted);
        if all_submitted {
            for _ in 0..CLEANUP_MAX_ROUNDS {
                if self.pending.is_empty() {
                    break;
                }
                self.drain_cleanup_completions();
                if self.pending.is_empty() {
                    break;
                }
                let ids: Vec<u64> = self.pending.keys().copied().collect();
                {
                    let mut submission = self.ring.submission();
                    for id in ids {
                        if submission.is_full() {
                            break;
                        }
                        let sqe = opcode::AsyncCancel::new(id)
                            .build()
                            .user_data(CANCEL_USER_DATA);
                        // SAFETY: The cancel request references no user buffer.
                        let _ = unsafe { submission.push(&sqe) };
                    }
                }
                let _ = self.ring.submit();
                self.drain_cleanup_completions();
                if self.pending.is_empty() {
                    break;
                }
                reactor_sleep();
            }
        }
        let pending = std::mem::take(&mut self.pending);
        for (_, pending) in pending {
            let PendingRead {
                fd,
                buffer,
                submitted,
                ..
            } = pending;
            if submitted {
                // The kernel can still write into this buffer. Leak the
                // mapping rather than returning it to the pool or unmapping.
                buffer.leak();
            } else {
                drop(buffer);
            }
            drop(fd);
        }
    }

    fn drain_cleanup_completions(&mut self) {
        let completed: Vec<u64> = self
            .ring
            .completion()
            .filter_map(|cqe| {
                let user_data = cqe.user_data();
                if user_data == WAKE_USER_DATA || user_data == CANCEL_USER_DATA {
                    None
                } else if self.pending.contains_key(&user_data) {
                    Some(user_data)
                } else {
                    None
                }
            })
            .collect();
        for id in completed {
            self.pending.remove(&id);
        }
    }
}

impl Drop for ReactorRunner {
    fn drop(&mut self) {
        self.reactor.close_and_fail_queued();
        self.cleanup_pending();
    }
}

struct UringInner {
    std_vfs: StdVfs,
    fd_cache: FdCache,
    buffer_pool: Arc<BufferPool>,
    reactors: Vec<Arc<Reactor>>,
    threads: Vec<JoinHandle<()>>,
    next_shard: AtomicUsize,
    ring_entries: u32,
    #[cfg(test)]
    test_read_error: Mutex<Option<i32>>,
}

impl Drop for UringInner {
    fn drop(&mut self) {
        signal_reactors(&self.reactors);
        let threads = std::mem::take(&mut self.threads);
        if threads.is_empty() {
            return;
        }
        if spawn_reaper(threads).is_err() {
            log::warn!("failed to spawn io_uring reaper thread");
        }
    }
}

#[allow(clippy::disallowed_types, clippy::disallowed_methods)]
fn spawn_reaper(threads: Vec<JoinHandle<()>>) -> io::Result<JoinHandle<()>> {
    std::thread::Builder::new()
        .name("slatedb-uring-reaper".into())
        .spawn(move || {
            join_reactor_threads(threads);
        })
}

fn signal_reactors(reactors: &[Arc<Reactor>]) {
    for reactor in reactors {
        reactor.close_and_fail_queued();
    }
}

fn join_reactor_threads(threads: Vec<JoinHandle<()>>) {
    for thread in threads {
        let _ = thread.join();
    }
}

fn stop_reactors_blocking(reactors: &[Arc<Reactor>], threads: Vec<JoinHandle<()>>) {
    signal_reactors(reactors);
    join_reactor_threads(threads);
}

#[cfg(test)]
async fn stop_reactors(reactors: &[Arc<Reactor>], threads: Vec<JoinHandle<()>>) {
    signal_reactors(reactors);
    #[allow(clippy::disallowed_methods)]
    let _ = tokio::task::spawn_blocking(move || join_reactor_threads(threads)).await;
}

/// A Linux VFS that reads file ranges through `io_uring` with `O_DIRECT`.
///
/// Clones share the file descriptor cache, buffer pool, and reactor threads.
/// Non-range operations delegate to [`StdVfs`]. Range reads align to
/// [`DIRECT_ALIGNMENT`] internally, so callers can use any byte range.
///
/// Local files must be on a filesystem that supports `O_DIRECT` and
/// `io_uring`, such as ext4 or xfs on local storage. Unsupported filesystems
/// fail fast with the underlying I/O error; there is no buffered fallback.
/// `remove` and `rename` evict cached descriptors so removed files release
/// their disk space.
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

        let std_vfs = StdVfs::new().with_max_open_file_handles(1);
        let fd_cache = FdCache::new(options.max_open_fds);
        let buffer_pool = Arc::new(BufferPool::new());
        let mut reactors = Vec::with_capacity(options.reactor_shards);
        let mut threads = Vec::with_capacity(options.reactor_shards);

        for shard in 0..options.reactor_shards {
            let reactor = match Reactor::new(options.ring_entries as usize) {
                Ok(reactor) => Arc::new(reactor),
                Err(err) => {
                    stop_reactors_blocking(&reactors, threads);
                    return Err(err);
                }
            };
            let ring = match IoUring::new(options.ring_entries) {
                Ok(ring) => ring,
                Err(err) => {
                    stop_reactors_blocking(&reactors, threads);
                    return Err(err);
                }
            };
            let reactor_thread = Arc::clone(&reactor);
            let thread = match spawn_reactor_thread(shard, reactor_thread, ring) {
                Ok(thread) => thread,
                Err(err) => {
                    stop_reactors_blocking(&reactors, threads);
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
                buffer_pool,
                reactors,
                threads,
                next_shard: AtomicUsize::new(0),
                ring_entries: options.ring_entries,
                #[cfg(test)]
                test_read_error: Mutex::new(None),
            }),
        })
    }

    async fn acquire_fd(&self, path: &Path) -> io::Result<Arc<File>> {
        if let Some(fd) = self.inner.fd_cache.get_cached(path) {
            return Ok(fd);
        }
        let fd_cache = self.inner.fd_cache.clone();
        let owned_path = path.to_path_buf();
        #[allow(clippy::disallowed_methods)]
        let result =
            tokio::task::spawn_blocking(move || fd_cache.open_and_cache(&owned_path)).await;
        match result {
            Ok(result) => result,
            Err(err) => Err(io::Error::other(err)),
        }
    }

    #[cfg(test)]
    fn inject_next_read_error(&self, errno: i32) {
        *self.inner.test_read_error.lock() = Some(errno);
    }

    async fn read_range(&self, path: &Path, range: Range<u64>) -> io::Result<Bytes> {
        if range.start >= range.end {
            self.acquire_fd(path).await?;
            return Ok(Bytes::new());
        }
        self.read_range_direct(path, range, None).await
    }

    async fn read_all(&self, path: &Path) -> io::Result<Bytes> {
        let fd = match self.acquire_fd(path).await {
            Ok(fd) => fd,
            Err(err) => {
                if is_direct_io_unsupported(&err) {
                    self.inner.fd_cache.invalidate(path);
                }
                return Err(err);
            }
        };
        let len = fd.metadata()?.len();
        if len == 0 {
            return Ok(Bytes::new());
        }
        self.read_range_direct(path, 0..len, Some(fd)).await
    }

    async fn read_range_direct(
        &self,
        path: &Path,
        range: Range<u64>,
        mut fd: Option<Arc<File>>,
    ) -> io::Result<Bytes> {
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
        let mut buffer = AlignedBuffer::new_pooled(aligned_len, &self.inner.buffer_pool)?;
        let mut total_read = 0usize;
        let mut last_resume: Option<usize> = None;

        loop {
            let remaining = aligned_len - total_read;
            let len = u32::try_from(remaining)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "range is too large"))?;
            let current_fd = match fd.take() {
                Some(fd) => fd,
                None => match self.acquire_fd(path).await {
                    Ok(fd) => fd,
                    Err(err) => {
                        if is_direct_io_unsupported(&err) {
                            self.inner.fd_cache.invalidate(path);
                        }
                        return Err(err);
                    }
                },
            };
            let (completion, receiver) = oneshot::channel();
            let job = ReadJob {
                fd: current_fd,
                buffer,
                offset: aligned_start + total_read as u64,
                buf_offset: total_read,
                len,
                completion,
            };
            let shard =
                self.inner.next_shard.fetch_add(1, Ordering::Relaxed) % self.inner.reactors.len();
            self.inner.reactors[shard].submit(job)?;

            let result = match receiver.await {
                Ok(result) => result,
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "io_uring reactor stopped",
                )),
            };
            #[cfg(test)]
            let result = match self.inner.test_read_error.lock().take() {
                Some(errno) => Err(io::Error::from_raw_os_error(errno)),
                None => result,
            };
            let (bytes_read, returned_fd, returned_buffer) = match result {
                Ok(value) => value,
                Err(err) => {
                    if is_direct_io_unsupported(&err) {
                        self.inner.fd_cache.invalidate(path);
                    }
                    return Err(err);
                }
            };
            fd = Some(returned_fd);
            buffer = returned_buffer;
            let bytes_read = bytes_read as usize;
            if bytes_read > remaining {
                return Err(io::Error::other(
                    "io_uring read returned more bytes than requested",
                ));
            }
            total_read += bytes_read;
            let needs_file_len = total_read < needed_end
                && bytes_read > 0
                && !total_read.is_multiple_of(DIRECT_ALIGNMENT);
            let file_len = if needs_file_len {
                fd.as_ref()
                    .expect("fd returned with buffer")
                    .metadata()?
                    .len()
            } else {
                0
            };
            match read_progress(
                bytes_read,
                total_read,
                needed_end,
                aligned_start,
                file_len,
                last_resume,
            ) {
                ReadProgress::Done => {
                    buffer.set_len(total_read);
                    let bytes = Bytes::from_owner(buffer);
                    return Ok(bytes.slice(needed_start..needed_end));
                }
                ReadProgress::Continue => {}
                ReadProgress::Resume { aligned_done } => {
                    total_read = aligned_done;
                    last_resume = Some(aligned_done);
                }
                ReadProgress::UnexpectedEof => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "failed to fill whole buffer",
                    ));
                }
                ReadProgress::NoProgress => {
                    return Err(io::Error::other(
                        "direct read returned an unaligned short read without progress",
                    ));
                }
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ReadProgress {
    Done,
    Continue,
    Resume { aligned_done: usize },
    UnexpectedEof,
    NoProgress,
}

fn read_progress(
    bytes_read: usize,
    total_read: usize,
    needed_end: usize,
    aligned_start: u64,
    file_len: u64,
    last_resume: Option<usize>,
) -> ReadProgress {
    if total_read >= needed_end {
        ReadProgress::Done
    } else if bytes_read == 0 {
        ReadProgress::UnexpectedEof
    } else if total_read.is_multiple_of(DIRECT_ALIGNMENT) {
        ReadProgress::Continue
    } else if aligned_start.saturating_add(total_read as u64) >= file_len {
        ReadProgress::UnexpectedEof
    } else {
        let aligned_done = (total_read / DIRECT_ALIGNMENT) * DIRECT_ALIGNMENT;
        if last_resume == Some(aligned_done) {
            ReadProgress::NoProgress
        } else {
            ReadProgress::Resume { aligned_done }
        }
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
        self.read_all(path).await
    }

    async fn create(&self, path: &Path) -> io::Result<Box<dyn VfsWriter>> {
        let writer = self.inner.std_vfs.create(path).await?;
        Ok(Box::new(UringDirectWriter {
            inner: writer,
            path: path.to_path_buf(),
            fd_cache: self.inner.fd_cache.clone(),
            std_vfs: self.inner.std_vfs.clone(),
        }))
    }

    async fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let from = from.to_path_buf();
        let to = to.to_path_buf();
        let fd_cache = self.inner.fd_cache.clone();
        let std_vfs = self.inner.std_vfs.clone();
        #[allow(clippy::disallowed_methods)]
        tokio::task::spawn_blocking(move || {
            fd_cache.invalidate(&from);
            fd_cache.invalidate(&to);
            std_vfs.invalidate_handle_cache(&from);
            std_vfs.invalidate_handle_cache(&to);
            let result = std::fs::rename(&from, &to);
            fd_cache.invalidate(&from);
            fd_cache.invalidate(&to);
            std_vfs.invalidate_handle_cache(&from);
            std_vfs.invalidate_handle_cache(&to);
            result
        })
        .await?
    }

    async fn remove(&self, path: &Path) -> io::Result<()> {
        let path = path.to_path_buf();
        let fd_cache = self.inner.fd_cache.clone();
        let std_vfs = self.inner.std_vfs.clone();
        #[allow(clippy::disallowed_methods)]
        tokio::task::spawn_blocking(move || {
            fd_cache.invalidate(&path);
            std_vfs.invalidate_handle_cache(&path);
            let result = std::fs::remove_file(&path);
            fd_cache.invalidate(&path);
            std_vfs.invalidate_handle_cache(&path);
            result
        })
        .await?
    }

    async fn warm(&self, path: &Path) -> io::Result<bool> {
        if self.inner.fd_cache.get_cached(path).is_some() {
            return Ok(true);
        }
        if self.inner.fd_cache.len() >= self.inner.fd_cache.capacity() {
            return Ok(false);
        }
        let fd_cache = self.inner.fd_cache.clone();
        let owned_path = path.to_path_buf();
        #[allow(clippy::disallowed_methods)]
        let result =
            tokio::task::spawn_blocking(move || fd_cache.open_and_cache(&owned_path)).await;
        match result.map_err(io::Error::other)? {
            Ok(_) => Ok(true),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(true),
            Err(err) if is_handle_exhaustion(&err) => Ok(false),
            Err(err) => Err(err),
        }
    }
}

#[derive(Debug)]
struct UringDirectWriter {
    inner: Box<dyn VfsWriter>,
    path: PathBuf,
    fd_cache: FdCache,
    std_vfs: StdVfs,
}

#[async_trait]
impl VfsWriter for UringDirectWriter {
    async fn write(&mut self, bytes: Bytes) -> io::Result<()> {
        self.inner.write(bytes).await
    }

    async fn finish(&mut self) -> io::Result<()> {
        self.inner.finish().await?;
        self.fd_cache.invalidate(&self.path);
        self.std_vfs.invalidate_handle_cache(&self.path);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;
    use std::time::Instant;

    static PROBE_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn test_vfs() -> UringDirectVfs {
        UringDirectVfs::new(UringDirectVfsOptions {
            ring_entries: 32,
            reactor_shards: 2,
            max_open_fds: 4,
        })
        .unwrap()
    }

    async fn direct_io_supported(dir: &Path) -> bool {
        let probe = dir.join(format!(
            ".direct_probe_{}_{}",
            std::process::id(),
            PROBE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        if std::fs::write(&probe, [1u8; DIRECT_ALIGNMENT]).is_err() {
            return false;
        }
        let supported = match UringDirectVfs::new(UringDirectVfsOptions {
            ring_entries: 8,
            reactor_shards: 1,
            max_open_fds: 2,
        }) {
            Ok(vfs) => matches!(
                vfs.read_range(&probe, 0..1).await,
                Ok(bytes) if bytes.as_ref() == [1u8]
            ),
            Err(_) => false,
        };
        let _ = std::fs::remove_file(&probe);
        supported
    }

    async fn disk_tempdir() -> Option<tempfile::TempDir> {
        let mut candidates = vec![std::env::temp_dir()];
        if let Some(path) = std::env::var_os("CARGO_TARGET_TMPDIR") {
            candidates.push(PathBuf::from(path));
        }
        candidates.push(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target"));
        for candidate in candidates {
            if std::fs::create_dir_all(&candidate).is_err() {
                continue;
            }
            let Ok(dir) = tempfile::Builder::new()
                .prefix("slatedb-uring-test-")
                .tempdir_in(&candidate)
            else {
                continue;
            };
            if direct_io_supported(dir.path()).await {
                return Some(dir);
            }
        }
        None
    }

    #[test]
    fn aligned_buffer_is_aligned_and_rounded_up() {
        let mut buffer = AlignedBuffer::new(10).unwrap();
        assert_eq!(buffer.capacity(), DIRECT_ALIGNMENT);
        assert_eq!(buffer.as_mut_ptr() as usize % DIRECT_ALIGNMENT, 0);
        assert_eq!(buffer.len(), 0);
        assert!(buffer.is_empty());
        // SAFETY: The buffer has capacity DIRECT_ALIGNMENT.
        unsafe {
            std::ptr::write_bytes(buffer.as_mut_ptr(), 0xAB, 10);
        }
        buffer.set_len(10);
        assert_eq!(buffer.as_ref().len(), 10);
        assert_eq!(buffer.len(), 10);
    }

    #[test]
    fn aligned_buffer_zero_length_avoids_mapping() {
        let buffer = AlignedBuffer::new(0).unwrap();
        assert_eq!(buffer.capacity(), 0);
        assert!(buffer.as_ref().is_empty());
    }

    #[test]
    fn aligned_buffer_mapping_has_dontfork_flag() {
        let mut buffer = AlignedBuffer::new(DIRECT_ALIGNMENT).unwrap();
        let addr = buffer.as_mut_ptr() as usize;
        let smaps = std::fs::read_to_string("/proc/self/smaps").unwrap();
        let mut in_mapping = false;
        let mut found = false;
        let mut dontfork = false;
        for line in smaps.lines() {
            if let Some((range, _)) = line.split_once(' ') {
                if let Some((start, end)) = range.split_once('-') {
                    if let (Ok(start), Ok(end)) = (
                        usize::from_str_radix(start, 16),
                        usize::from_str_radix(end, 16),
                    ) {
                        in_mapping = addr >= start && addr < end;
                        if in_mapping {
                            found = true;
                        }
                        continue;
                    }
                }
            }
            if in_mapping {
                if let Some(flags) = line.strip_prefix("VmFlags:") {
                    dontfork = flags.split_whitespace().any(|flag| flag == "dc");
                    break;
                }
            }
        }
        assert!(found, "mapping for {addr:#x} not found in smaps");
        assert!(dontfork, "MADV_DONTFORK does not set VM_DONTCOPY");
    }

    #[test]
    fn pooled_buffer_is_reused_and_bytes_slicing_is_zero_copy() {
        let pool = Arc::new(BufferPool::new());
        let mut buffer = AlignedBuffer::new_pooled(10, &pool).unwrap();
        let base = buffer.as_mut_ptr() as usize;
        // SAFETY: The buffer has capacity DIRECT_ALIGNMENT.
        unsafe {
            std::ptr::write_bytes(buffer.as_mut_ptr(), 0x5A, 100);
        }
        buffer.set_len(100);
        let bytes = Bytes::from_owner(buffer);
        let slice = bytes.slice(10..20);
        assert_eq!(slice.as_ref(), [0x5A; 10]);
        assert_eq!(slice.as_ptr() as usize, base + 10);
        drop(slice);
        drop(bytes);

        let mut reused = AlignedBuffer::new_pooled(10, &pool).unwrap();
        assert_eq!(reused.as_mut_ptr() as usize, base);
        drop(reused);
        assert_eq!(pool.state.lock().free_bytes, DIRECT_ALIGNMENT);
    }

    #[test]
    fn buffer_pool_stays_bounded() {
        let pool = Arc::new(BufferPool::new());
        let mut buffers = Vec::new();
        for _ in 0..(POOL_MAX_FREE_BYTES / POOL_MAX_CLASS + 4) {
            buffers.push(AlignedBuffer::new_pooled(POOL_MAX_CLASS, &pool).unwrap());
        }
        drop(buffers);
        let state = pool.state.lock();
        assert!(state.free_bytes <= POOL_MAX_FREE_BYTES);
    }

    #[tokio::test]
    async fn should_open_files_with_direct_io() {
        let Some(dir) = disk_tempdir().await else {
            return;
        };
        let path = dir.path().join("direct.obj");
        std::fs::write(&path, b"direct").unwrap();
        let vfs = test_vfs();
        let handle = vfs.inner.fd_cache.open_and_cache(&path).unwrap();
        // SAFETY: `handle` owns a valid file descriptor.
        let flags = unsafe { libc::fcntl(handle.as_raw_fd(), libc::F_GETFL) };
        assert_ne!(flags & libc::O_DIRECT, 0);
        assert_eq!(vfs.read_range(&path, 0..6).await.unwrap(), "direct");
    }

    #[tokio::test]
    async fn should_reuse_cached_direct_fds_across_reads() {
        let Some(dir) = disk_tempdir().await else {
            return;
        };
        let path = dir.path().join("reuse.obj");
        std::fs::write(&path, b"reused").unwrap();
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
    fn should_evict_only_idle_fds() {
        let dir = tempfile::tempdir().unwrap();
        let cache = FdCache::new(4);
        let paths = ["a", "b", "c"].map(|name| {
            let path = dir.path().join(name);
            std::fs::write(&path, name).unwrap();
            path
        });
        let mut active = None;
        for (index, path) in paths.iter().enumerate() {
            let handle = Arc::new(File::open(path).unwrap());
            cache.insert_if_generation(path, cache.current_generation(), handle.clone());
            if index == 0 {
                active = Some(handle);
            }
        }
        assert_eq!(cache.len(), 3);
        assert!(active.is_some());
        cache.evict_idle();
        assert_eq!(cache.len(), 1);
        assert!(cache.get_cached(&paths[0]).is_some());
        assert!(cache.get_cached(&paths[1]).is_none());
        assert!(cache.get_cached(&paths[2]).is_none());
    }

    #[tokio::test]
    async fn should_retry_open_after_emfile_eviction() {
        let Some(dir) = disk_tempdir().await else {
            return;
        };
        let first = dir.path().join("first");
        let second = dir.path().join("second");
        std::fs::write(&first, b"first").unwrap();
        std::fs::write(&second, b"second").unwrap();
        let cache = FdCache::new(4);
        cache.open_and_cache(&first).unwrap();
        assert_eq!(cache.len(), 1);
        cache.fail_next_open_with_emfile();
        let handle = cache.open_and_cache(&second).unwrap();
        assert!(is_live_handle(&handle));
        assert!(cache.get_cached(&first).is_none());
        assert!(cache.get_cached(&second).is_some());
    }

    #[tokio::test]
    async fn should_evict_cached_fd_after_read_einval() {
        let Some(dir) = disk_tempdir().await else {
            return;
        };
        let path = dir.path().join("cached.obj");
        std::fs::write(&path, b"cached").unwrap();
        let vfs = test_vfs();
        assert_eq!(vfs.read_range(&path, 0..6).await.unwrap(), "cached");
        assert_eq!(vfs.inner.fd_cache.len(), 1);
        vfs.inject_next_read_error(libc::EINVAL);
        let err = vfs.read_range(&path, 0..6).await.unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EINVAL));
        assert_eq!(vfs.inner.fd_cache.len(), 0);
        assert_eq!(vfs.read_range(&path, 0..6).await.unwrap(), "cached");
    }

    #[tokio::test]
    async fn should_evict_unlinked_cached_fd() {
        let Some(dir) = disk_tempdir().await else {
            return;
        };
        let path = dir.path().join("unlinked.obj");
        std::fs::write(&path, b"old").unwrap();
        let vfs = test_vfs();
        assert_eq!(vfs.read_range(&path, 0..3).await.unwrap(), "old");
        assert_eq!(vfs.inner.fd_cache.len(), 1);
        std::fs::remove_file(&path).unwrap();
        assert!(vfs.inner.fd_cache.get_cached(&path).is_none());
        assert_eq!(vfs.inner.fd_cache.len(), 0);
        let err = vfs.read_range(&path, 0..3).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        std::fs::write(&path, b"new").unwrap();
        assert_eq!(vfs.read_range(&path, 0..3).await.unwrap(), "new");
    }

    #[tokio::test]
    async fn should_fail_fast_when_direct_io_is_unavailable() {
        let vfs = test_vfs();
        let proc_version = Path::new("/proc/version");
        let err = vfs.read_range(proc_version, 0..5).await.unwrap_err();
        assert!(
            is_direct_io_unsupported(&err),
            "unexpected direct-I/O error: {err}"
        );
        let err = vfs.read(proc_version).await.unwrap_err();
        assert!(
            is_direct_io_unsupported(&err),
            "unexpected direct-I/O error: {err}"
        );
        let err = vfs.warm(proc_version).await.unwrap_err();
        assert!(
            is_direct_io_unsupported(&err),
            "unexpected direct-I/O error: {err}"
        );
        let err = vfs.read_range(proc_version, 5..5).await.unwrap_err();
        assert!(
            is_direct_io_unsupported(&err),
            "unexpected direct-I/O error: {err}"
        );
    }

    #[test]
    fn read_progress_handles_aligned_and_short_reads() {
        let aligned_start = 0;
        let file_len = 100_000;
        assert_eq!(
            read_progress(
                DIRECT_ALIGNMENT,
                DIRECT_ALIGNMENT,
                DIRECT_ALIGNMENT * 2,
                aligned_start,
                file_len,
                None
            ),
            ReadProgress::Continue
        );
        assert_eq!(
            read_progress(
                100,
                100,
                DIRECT_ALIGNMENT * 2,
                aligned_start,
                file_len,
                None
            ),
            ReadProgress::Resume { aligned_done: 0 }
        );
        assert_eq!(
            read_progress(
                100,
                100,
                DIRECT_ALIGNMENT * 2,
                aligned_start,
                file_len,
                Some(0)
            ),
            ReadProgress::NoProgress
        );
        assert_eq!(
            read_progress(
                DIRECT_ALIGNMENT + 512,
                DIRECT_ALIGNMENT + 512,
                DIRECT_ALIGNMENT * 3,
                aligned_start,
                file_len,
                Some(0)
            ),
            ReadProgress::Resume {
                aligned_done: DIRECT_ALIGNMENT
            }
        );
        assert_eq!(
            read_progress(
                512,
                DIRECT_ALIGNMENT + 512,
                DIRECT_ALIGNMENT * 3,
                aligned_start,
                file_len,
                Some(DIRECT_ALIGNMENT)
            ),
            ReadProgress::NoProgress
        );
        assert_eq!(
            read_progress(
                0,
                DIRECT_ALIGNMENT,
                DIRECT_ALIGNMENT * 2,
                aligned_start,
                file_len,
                None
            ),
            ReadProgress::UnexpectedEof
        );
        assert_eq!(
            read_progress(
                DIRECT_ALIGNMENT,
                DIRECT_ALIGNMENT * 2,
                DIRECT_ALIGNMENT * 2,
                aligned_start,
                file_len,
                None
            ),
            ReadProgress::Done
        );
        assert_eq!(
            read_progress(
                DIRECT_ALIGNMENT * 2,
                DIRECT_ALIGNMENT * 2,
                5000,
                aligned_start,
                file_len,
                None
            ),
            ReadProgress::Done
        );
        assert_eq!(
            read_progress(100, 100, DIRECT_ALIGNMENT, aligned_start, 100, None),
            ReadProgress::UnexpectedEof
        );
        assert_eq!(
            read_progress(
                100,
                100,
                DIRECT_ALIGNMENT,
                DIRECT_ALIGNMENT as u64,
                DIRECT_ALIGNMENT as u64 + 100,
                None
            ),
            ReadProgress::UnexpectedEof
        );
    }

    #[tokio::test]
    async fn should_read_large_multi_mb_ranges() {
        let Some(dir) = disk_tempdir().await else {
            return;
        };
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
        assert_eq!(vfs.read(&path).await.unwrap().as_ref(), &data);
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
        let Some(dir) = disk_tempdir().await else {
            return;
        };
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
        let err = vfs
            .read_range(&dir.path().join("missing"), 0..0)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        assert!(vfs.read_range(&path, 0..0).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn should_read_files_smaller_than_alignment() {
        let Some(dir) = disk_tempdir().await else {
            return;
        };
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
        assert_eq!(vfs.read(&path).await.unwrap(), "small");
    }

    #[tokio::test]
    async fn should_read_ranges_concurrently_through_shared_cache() {
        let Some(dir) = disk_tempdir().await else {
            return;
        };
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
        let Some(dir) = disk_tempdir().await else {
            return;
        };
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
        let Some(dir) = disk_tempdir().await else {
            return;
        };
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

    fn read_job_for(path: &Path) -> (ReadJob, oneshot::Receiver<ReadResult>) {
        let file = Arc::new(File::open(path).unwrap());
        let buffer = AlignedBuffer::new(16).unwrap();
        let (completion, receiver) = oneshot::channel();
        (
            ReadJob {
                fd: file,
                buffer,
                offset: 0,
                buf_offset: 0,
                len: 16,
                completion,
            },
            receiver,
        )
    }

    #[tokio::test]
    async fn should_fail_queued_and_new_submissions_after_close() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        std::fs::write(&path, b"hello").unwrap();
        let reactor = Arc::new(Reactor::new(8).unwrap());
        let (job, receiver) = read_job_for(&path);
        reactor.submit(job).unwrap();
        reactor.close_and_fail_queued();
        let err = receiver.await.unwrap().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);

        let (job, _receiver) = read_job_for(&path);
        let err = reactor.submit(job).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    }

    #[tokio::test]
    async fn reactor_runner_drop_fails_unsubmitted_pending() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        std::fs::write(&path, b"hello").unwrap();
        let (job, receiver) = read_job_for(&path);
        let ReadJob {
            fd,
            buffer,
            offset,
            buf_offset,
            len,
            completion,
        } = job;
        let reactor = Arc::new(Reactor::new(8).unwrap());
        let ring = IoUring::new(8).unwrap();
        let mut runner = ReactorRunner::new(reactor, ring);
        runner.pending.insert(
            1,
            PendingRead {
                fd,
                buffer,
                offset,
                buf_offset,
                len,
                completion: Some(completion),
                submitted: false,
                retries: 0,
            },
        );
        drop(runner);
        let err = receiver.await.unwrap().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    }

    #[tokio::test]
    async fn stop_reactors_joins_on_blocking_pool() {
        let done = Arc::new(AtomicBool::new(false));
        let flag = done.clone();
        let thread = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            flag.store(true, Ordering::SeqCst);
        });
        stop_reactors(&[], vec![thread]).await;
        assert!(done.load(Ordering::SeqCst));
    }

    #[test]
    fn uring_inner_drop_returns_before_reactor_join() {
        let thread = std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(200));
        });
        let inner = UringInner {
            std_vfs: StdVfs::new().with_max_open_file_handles(1),
            fd_cache: FdCache::new(1),
            buffer_pool: Arc::new(BufferPool::new()),
            reactors: Vec::new(),
            threads: vec![thread],
            next_shard: AtomicUsize::new(0),
            ring_entries: 8,
            test_read_error: Mutex::new(None),
        };
        let start = Instant::now();
        drop(inner);
        assert!(start.elapsed() < Duration::from_millis(100));
    }
}
