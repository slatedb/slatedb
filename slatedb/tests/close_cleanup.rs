use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;

use async_trait::async_trait;
use slatedb::config::{CloseOptions, FlushType};
use slatedb::object_store::memory::InMemory;
use slatedb::wal::{
    WalError, WalFlushResult, WalIterator, WalObserver, WalRows, WalStatus, WalStatusListener,
    WalWriter, WriterInit, WriterInitResult, WriterManifest,
};
use slatedb::{CloseReason, Db, ErrorKind};

#[derive(Default)]
struct Faults {
    close_calls: AtomicUsize,
    flush_calls: AtomicUsize,
    fail_flush: AtomicBool,
}

struct EmptyReplay;

#[async_trait]
impl WalIterator for EmptyReplay {
    async fn next(&mut self) -> Result<Option<WalRows>, WalError> {
        Ok(None)
    }
}

struct Init(Arc<Faults>);

#[async_trait]
impl WriterInit for Init {
    async fn fence_and_init(
        &self,
        manifest: &mut WriterManifest,
    ) -> Result<WriterInitResult, WalError> {
        Ok(WriterInitResult {
            replay_iterator: Box::new(EmptyReplay),
            wal_writer: Box::new(Writer {
                faults: Arc::clone(&self.0),
                status: WalStatus {
                    estimated_bytes: 0,
                    last_flushed_wal_id: manifest.replay_after_wal_id(),
                    last_flushed_seq: None,
                    buffered_wal_entries_count: 0,
                    closed_reason: None,
                },
            }),
        })
    }
}

struct Writer {
    faults: Arc<Faults>,
    status: WalStatus,
}

struct Observer(WalStatus);

impl WalObserver for Observer {
    fn status(&self) -> Result<WalStatus, WalStatus> {
        Ok(self.0.clone())
    }

    fn subscribe(&self, _: WalStatusListener) -> Result<(), WalError> {
        Ok(())
    }
}

#[async_trait]
impl WalWriter for Writer {
    async fn append(&mut self, _: &[slatedb::RowEntry]) -> Result<(), WalError> {
        Err(WalError::Closed)
    }

    async fn flush(&mut self) -> Result<WalFlushResult, WalError> {
        self.faults.flush_calls.fetch_add(1, Ordering::SeqCst);
        if self.faults.fail_flush.load(Ordering::SeqCst) {
            return Err(WalError::Unavailable(Arc::new(std::io::Error::other(
                "injected final flush failure",
            ))));
        }
        Ok(WalFlushResult {
            wal_id: self.status.last_flushed_wal_id,
            completion: Box::pin(async { Ok(()) }),
        })
    }

    fn observer(&self) -> Box<dyn WalObserver> {
        Box::new(Observer(self.status.clone()))
    }

    fn status(&self) -> Result<WalStatus, WalStatus> {
        Ok(self.status.clone())
    }

    async fn close(&mut self) -> Result<(), WalError> {
        self.faults.close_calls.fetch_add(1, Ordering::SeqCst);
        Err(WalError::Fenced)
    }
}

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error("database operation failed")]
    Database(#[from] slatedb::Error),
    #[error("database close exceeded the test deadline")]
    Deadline(#[from] tokio::time::error::Elapsed),
}

async fn close(fail_flush: bool) -> Result<Result<(), slatedb::Error>, TestError> {
    let faults = Arc::new(Faults::default());
    let db = Db::builder("close-cleanup", Arc::new(InMemory::new()))
        .with_wal_writer(Box::new(Init(Arc::clone(&faults))))
        .build()
        .await?;
    faults.flush_calls.store(0, Ordering::SeqCst);
    faults.fail_flush.store(fail_flush, Ordering::SeqCst);
    let options = CloseOptions::default().with_flush_type(Some(FlushType::Wal));
    let result =
        tokio::time::timeout(Duration::from_secs(10), db.close_with_options(options)).await?;
    assert_eq!(faults.close_calls.load(Ordering::SeqCst), 1);
    if fail_flush {
        assert!(faults.flush_calls.load(Ordering::SeqCst) > 0);
    }
    Ok(result)
}

#[tokio::test]
async fn wal_cleanup_failure_reaches_public_close() -> Result<(), TestError> {
    let result = close(false).await?;
    assert!(matches!(result, Err(error) if error.kind() == ErrorKind::Closed(CloseReason::Fenced)));
    Ok(())
}

#[tokio::test]
async fn final_flush_failure_keeps_precedence_and_still_closes_the_writer() -> Result<(), TestError>
{
    let result = close(true).await?;
    assert!(matches!(result, Err(error) if error.kind() == ErrorKind::Unavailable));
    Ok(())
}
