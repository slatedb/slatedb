use std::sync::Arc;

use object_store::path::Path;
use slatedb::wal::WalReader as _;
use tokio::sync::Mutex;

use crate::error::Error;
use crate::object_store::ObjectStore;
use crate::types::RowEntry;

/// Options controlling how the native SlateDB WAL reader fetches WAL SSTs.
#[derive(Clone, Debug, uniffi::Record)]
pub struct SlateDbWalReaderOptions {
    /// Shared soft limit on bytes buffered across WAL SSTs.
    #[uniffi(default = 134217728)]
    pub max_buffered_bytes: u64,
    /// Shared limit on concurrent WAL SST fetch tasks.
    #[uniffi(default = 128)]
    pub max_fetch_tasks: u64,
    /// Target number of bytes in each WAL SST fetch.
    #[uniffi(default = 4194304)]
    pub read_ahead_bytes: u64,
}

impl Default for SlateDbWalReaderOptions {
    fn default() -> Self {
        Self {
            max_buffered_bytes: 4 * 1024,
            max_fetch_tasks: 2,
            read_ahead_bytes: 1024 * 1024,
        }
    }
}

impl TryFrom<SlateDbWalReaderOptions> for slatedb::wal::SlateDbWalReaderOptions {
    type Error = Error;

    fn try_from(options: SlateDbWalReaderOptions) -> Result<Self, Self::Error> {
        Ok(Self {
            max_buffered_bytes: positive_usize(options.max_buffered_bytes, "max_buffered_bytes")?,
            max_fetch_tasks: positive_usize(options.max_fetch_tasks, "max_fetch_tasks")?,
            read_ahead_bytes: positive_usize(options.read_ahead_bytes, "read_ahead_bytes")?,
        })
    }
}

fn positive_usize(value: u64, field: &'static str) -> Result<usize, Error> {
    if value == 0 {
        return Err(Error::Invalid {
            message: format!("{field} must be greater than zero"),
        });
    }
    usize::try_from(value).map_err(|_| Error::Invalid {
        message: format!("{field} is too large for this platform"),
    })
}

/// Rows from one fully consumed WAL file.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct WalRows {
    /// Rows stored in the WAL file. Empty fence WALs produce an empty vector.
    pub rows: Vec<RowEntry>,
    /// Last WAL file ID fully consumed by this batch.
    pub last_consumed_wal_file_id: u64,
    /// Epoch of the writer that wrote the WAL file. `None` for fence files and older WAL files.
    pub writer_epoch: Option<u64>,
}

impl From<slatedb::wal::WalRows> for WalRows {
    fn from(rows: slatedb::wal::WalRows) -> Self {
        Self {
            rows: rows.rows.into_iter().map(Into::into).collect(),
            last_consumed_wal_file_id: rows.last_consumed_wal_file_id,
            writer_epoch: rows.writer_epoch,
        }
    }
}

/// Live iterator over SlateDB WAL files starting at a required WAL file ID.
#[derive(uniffi::Object)]
pub struct SlateDbWalIterator {
    inner: Mutex<Box<dyn slatedb::wal::WalIterator>>,
}

impl SlateDbWalIterator {
    fn new(inner: Box<dyn slatedb::wal::WalIterator>) -> Self {
        Self {
            inner: Mutex::new(inner),
        }
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl SlateDbWalIterator {
    /// Returns rows from the next fully consumed WAL file. When it reaches the
    /// current tail, this call waits for the next WAL file rather than ending.
    pub async fn next(&self) -> Result<Option<WalRows>, Error> {
        let mut iterator = self.inner.lock().await;
        Ok(iterator.next().await?.map(Into::into))
    }
}

/// CDC reader backed by SlateDB's native live WAL reader.
#[derive(uniffi::Object)]
pub struct SlateDbWalReader {
    inner: slatedb::wal::SlateDbWalReader,
}

impl SlateDbWalReader {
    fn build(
        path: String,
        object_store: Arc<ObjectStore>,
        wal_object_store: Option<Arc<ObjectStore>>,
        options: SlateDbWalReaderOptions,
    ) -> Result<Arc<Self>, Error> {
        let options = options.try_into()?;
        let path = Path::from(path);
        let mut builder = slatedb::wal::SlateDbWalReaderBuilder::new()
            .with_object_store(Arc::clone(&object_store.inner))
            .with_path(path)
            .with_options(options);
        if let Some(wal_object_store) = wal_object_store {
            builder = builder.with_wal_object_store(Arc::clone(&wal_object_store.inner));
        }
        let inner = builder.build()?;
        Ok(Arc::new(Self { inner }))
    }
}

#[uniffi::export]
impl SlateDbWalReader {
    /// Opens a reader when the manifest and WAL use the same object store.
    #[uniffi::constructor]
    pub fn new(path: String, object_store: Arc<ObjectStore>) -> Result<Arc<Self>, Error> {
        Self::build(path, object_store, None, SlateDbWalReaderOptions::default())
    }

    /// Opens a reader with explicit fetch options.
    #[uniffi::constructor]
    pub fn with_options(
        path: String,
        object_store: Arc<ObjectStore>,
        options: SlateDbWalReaderOptions,
    ) -> Result<Arc<Self>, Error> {
        Self::build(path, object_store, None, options)
    }

    /// Opens a reader for a database with a dedicated WAL object store.
    #[uniffi::constructor]
    pub fn with_wal_object_store(
        path: String,
        object_store: Arc<ObjectStore>,
        wal_object_store: Arc<ObjectStore>,
    ) -> Result<Arc<Self>, Error> {
        Self::build(
            path,
            object_store,
            Some(wal_object_store),
            SlateDbWalReaderOptions::default(),
        )
    }

    /// Opens a reader for a dedicated WAL object store with explicit options.
    #[uniffi::constructor]
    pub fn with_wal_object_store_and_options(
        path: String,
        object_store: Arc<ObjectStore>,
        wal_object_store: Arc<ObjectStore>,
        options: SlateDbWalReaderOptions,
    ) -> Result<Arc<Self>, Error> {
        Self::build(path, object_store, Some(wal_object_store), options)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl SlateDbWalReader {
    /// Returns a snapshot of the current WAL tail after replay_after_wal_id, or
    /// the supplied ID when no later WAL file exists.
    pub async fn last_wal_file_id(&self, replay_after_wal_id: u64) -> Result<u64, Error> {
        Ok(self.inner.last_wal_file_id(replay_after_wal_id).await?)
    }

    /// Opens a live iterator starting at start_wal_file_id. The iterator waits
    /// and polls internally when it reaches the current WAL tail.
    pub async fn iterator(&self, start_wal_file_id: u64) -> Result<Arc<SlateDbWalIterator>, Error> {
        let iterator = self.inner.iterator((start_wal_file_id..).into()).await?;
        Ok(Arc::new(SlateDbWalIterator::new(iterator)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_zero_reader_options() {
        let options = SlateDbWalReaderOptions {
            max_buffered_bytes: 0,
            ..SlateDbWalReaderOptions::default()
        };
        assert!(matches!(
            slatedb::wal::SlateDbWalReaderOptions::try_from(options),
            Err(Error::Invalid { .. })
        ));
    }

    #[test]
    fn converts_wal_rows_writer_epoch() {
        let with_epoch = WalRows::from(slatedb::wal::WalRows {
            rows: vec![],
            last_consumed_wal_file_id: 2,
            writer_epoch: Some(7),
        });
        assert_eq!(with_epoch.last_consumed_wal_file_id, 2);
        assert_eq!(with_epoch.writer_epoch, Some(7));

        let without_epoch = WalRows::from(slatedb::wal::WalRows {
            rows: vec![],
            last_consumed_wal_file_id: 1,
            writer_epoch: None,
        });
        assert_eq!(without_epoch.last_consumed_wal_file_id, 1);
        assert_eq!(without_epoch.writer_epoch, None);
    }
}
