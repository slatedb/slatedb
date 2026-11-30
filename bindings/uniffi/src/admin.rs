use crate::builder::CloneBuilder;
use crate::cancellation::CancellationToken;
use crate::config::{
    CheckpointOptions, CompactionWorkerOptions, CompactorOptions, GarbageCollectorOptions,
};
use crate::error::{Error, SlateDbError};
use crate::runtime;
use crate::types::{
    try_checkpoint_id_from_str, Checkpoint, CheckpointCreateResult, CloneSourceSpec, Compaction,
    CompactionSpec, CompactorStateView, VersionedCompactions, VersionedManifest,
};
use chrono::{DateTime, Utc};
use std::future::Future;
use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;
use ulid::Ulid;

fn into_u64_bounds(
    from: Option<u64>,
    to: Option<u64>,
) -> Result<(Bound<u64>, Bound<u64>), SlateDbError> {
    Ok((
        from.map_or(Bound::Unbounded, Bound::Included),
        to.map_or(Bound::Unbounded, Bound::Excluded),
    ))
}

/// Administrative read/query handle for SlateDB.
#[derive(uniffi::Object)]
pub struct Admin {
    pub(crate) inner: Arc<slatedb::admin::Admin>,
}

#[uniffi::export(async_runtime = "tokio")]
impl Admin {
    /// Reads a specific manifest by ID, or the latest when `id` is `None`.
    pub async fn read_manifest(&self, id: Option<u64>) -> Result<Option<VersionedManifest>, Error> {
        let manifest = self.inner.read_manifest(id).await?;
        Ok(manifest.as_ref().map(VersionedManifest::from))
    }

    /// Lists manifests inside the half-open ID range `[from, to)`.
    pub async fn list_manifests(
        &self,
        from: Option<u64>,
        to: Option<u64>,
    ) -> Result<Vec<VersionedManifest>, Error> {
        let bounds = into_u64_bounds(from, to)?;
        let manifests = self.inner.list_manifests(bounds).await?;
        Ok(manifests.iter().map(VersionedManifest::from).collect())
    }

    /// Reads a specific compactions file by ID, or the latest when `id` is `None`.
    pub async fn read_compactions(
        &self,
        id: Option<u64>,
    ) -> Result<Option<VersionedCompactions>, Error> {
        let compactions = self.inner.read_compactions(id).await?;
        Ok(compactions.as_ref().map(VersionedCompactions::from))
    }

    /// Reads a compaction by ULID string from a specific or latest compactions file.
    pub async fn read_compaction(
        &self,
        compaction_id: String,
        compactions_id: Option<u64>,
    ) -> Result<Option<Compaction>, Error> {
        let compaction_id = Ulid::from_string(&compaction_id)
            .map_err(|source| SlateDbError::InvalidCompactionId { source })?;
        let compaction = self
            .inner
            .read_compaction(compaction_id, compactions_id)
            .await?;
        Ok(compaction.as_ref().map(Compaction::from))
    }

    /// Reads the latest compactor state view.
    pub async fn read_compactor_state_view(&self) -> Result<CompactorStateView, Error> {
        let view = self.inner.read_compactor_state_view().await?;
        Ok((&view).into())
    }

    /// Submits a compaction. The stored spec lists SST views before sorted runs
    /// and keeps the order within each group.
    ///
    /// ## Returns
    /// - `Ok(Compaction)`: The submitted compaction.
    /// - `Err`: If submission fails or garbage collection prevents confirmation of the write.
    pub async fn submit_compaction(&self, spec: CompactionSpec) -> Result<Compaction, Error> {
        let compaction = self.inner.submit_compaction((&spec).try_into()?).await?;
        Ok(Compaction::from(&compaction))
    }

    /// Lists compactions files inside the half-open ID range `[from, to)`.
    pub async fn list_compactions(
        &self,
        from: Option<u64>,
        to: Option<u64>,
    ) -> Result<Vec<VersionedCompactions>, Error> {
        let bounds = into_u64_bounds(from, to)?;
        let compactions = self.inner.list_compactions(bounds).await?;
        Ok(compactions.iter().map(VersionedCompactions::from).collect())
    }

    /// Lists checkpoints, optionally filtering by exact name.
    pub async fn list_checkpoints(
        &self,
        name_filter: Option<String>,
    ) -> Result<Vec<Checkpoint>, Error> {
        let checkpoints = self.inner.list_checkpoints(name_filter.as_deref()).await?;
        Ok(checkpoints.iter().map(Checkpoint::from).collect())
    }

    /// Runs the garbage collector once with the provided options.
    ///
    /// When `options` is `None`, SlateDB's default garbage collector options are used.
    pub async fn run_gc_once(&self, options: Option<GarbageCollectorOptions>) -> Result<(), Error> {
        let options = options.map_or_else(
            slatedb::config::GarbageCollectorOptions::default,
            Into::into,
        );
        self.inner.run_gc_once(options).await.map_err(Into::into)
    }

    /// Runs the garbage collector in the foreground until `cancellation_token`
    /// is cancelled, then shuts it down and returns.
    ///
    /// When `options` is `None`, SlateDB's default garbage collector options are used.
    pub async fn run_gc(
        &self,
        cancellation_token: Arc<CancellationToken>,
        options: Option<GarbageCollectorOptions>,
    ) -> Result<(), Error> {
        let options = options.map_or_else(
            slatedb::config::GarbageCollectorOptions::default,
            Into::into,
        );
        self.run_loop(&cancellation_token, |admin, token| async move {
            admin.run_gc_with_options(token, options).await
        })
        .await
    }

    /// Runs the compactor in the foreground until `cancellation_token` is
    /// cancelled, then shuts it down and returns.
    ///
    /// When `options` is `None`, SlateDB's default compactor options are used,
    /// which embed a compaction worker. A deployment whose workers are
    /// separate processes passes options with `worker` unset.
    pub async fn run_compactor(
        &self,
        cancellation_token: Arc<CancellationToken>,
        options: Option<CompactorOptions>,
    ) -> Result<(), Error> {
        let options = options
            .map(slatedb::config::CompactorOptions::try_from)
            .transpose()?
            .unwrap_or_default();
        self.run_loop(&cancellation_token, |admin, token| async move {
            admin.run_compactor_with_options(token, options).await
        })
        .await
    }

    /// Runs a standalone compaction worker in the foreground until
    /// `cancellation_token` is cancelled, then shuts it down and returns.
    ///
    /// When `options` is `None`, SlateDB's default worker options are used.
    pub async fn run_compaction_worker(
        &self,
        cancellation_token: Arc<CancellationToken>,
        options: Option<CompactionWorkerOptions>,
    ) -> Result<(), Error> {
        let options = options
            .map(slatedb::config::CompactionWorkerOptions::try_from)
            .transpose()?
            .unwrap_or_default();
        self.run_loop(&cancellation_token, |admin, token| async move {
            admin
                .run_compaction_worker_with_options(token, options)
                .await
        })
        .await
    }

    /// Looks up a timestamp for the provided sequence number.
    pub async fn get_timestamp_for_sequence(
        &self,
        seq: u64,
        round_up: bool,
    ) -> Result<Option<i64>, Error> {
        let timestamp = self.inner.get_timestamp_for_sequence(seq, round_up).await?;
        Ok(timestamp.map(|ts| ts.timestamp()))
    }

    /// Looks up a sequence number for the provided Unix UTC timestamp seconds.
    pub async fn get_sequence_for_timestamp(
        &self,
        timestamp_secs: i64,
        round_up: bool,
    ) -> Result<Option<u64>, Error> {
        let timestamp = DateTime::<Utc>::from_timestamp(timestamp_secs, 0)
            .ok_or(SlateDbError::InvalidTimestampSeconds { timestamp_secs })?;
        self.inner
            .get_sequence_for_timestamp(timestamp, round_up)
            .await
            .map_err(Into::into)
    }

    /// Creates a checkpoint of the db stored in the object store at the specified path using the
    /// provided options.
    pub async fn create_detached_checkpoint(
        &self,
        options: &CheckpointOptions,
    ) -> Result<CheckpointCreateResult, Error> {
        Ok(CheckpointCreateResult::from(
            self.inner
                .create_detached_checkpoint(&slatedb::config::CheckpointOptions::try_from(options)?)
                .await?,
        ))
    }

    /// Refresh the lifetime of an existing checkpoint.
    pub async fn refresh_checkpoint(
        &self,
        id: String,
        lifetime_ms: Option<u64>,
    ) -> Result<(), Error> {
        self.inner
            .refresh_checkpoint(
                try_checkpoint_id_from_str(&id)?,
                lifetime_ms.map(Duration::from_millis),
            )
            .await
            .map_err(Into::into)
    }

    /// Deletes the checkpoint with the specified id.
    pub async fn delete_checkpoint(&self, id: String) -> Result<(), Error> {
        self.inner
            .delete_checkpoint(try_checkpoint_id_from_str(&id)?)
            .await
            .map_err(Into::into)
    }

    /// Deletes the database: releases the checkpoints it pinned in the
    /// databases it was cloned from, then removes every object under its path.
    ///
    /// With `confirm` false nothing is deleted and the paths that would be are
    /// returned. With `confirm` true the deleted paths are returned. A path that
    /// holds objects but no SlateDB manifest is refused. Idempotent.
    pub async fn delete_db(&self, confirm: bool) -> Result<Vec<String>, Error> {
        self.inner.delete_db(confirm).await.map_err(Into::into)
    }

    pub fn create_clone_builder_from_source(
        &self,
        source: CloneSourceSpec,
    ) -> Result<Arc<CloneBuilder>, Error> {
        Ok(CloneBuilder::new(
            self.inner
                .create_clone_builder_from_source(source.try_into()?),
        ))
    }
}

impl Admin {
    /// Runs one of the engine's foreground loops as a task on the dedicated
    /// runtime, under a child of the caller's token. An already cancelled
    /// token returns before the loop starts: the engine's loops start, and
    /// the compactor claims its epoch, before they look at the token. The
    /// loop is a task rather than part of this future because the engine
    /// stops a loop only through `stop()` in its `select!`; a loop dropped
    /// with a cancelled foreign future would leave its tasks running on the
    /// process-wide runtime with nothing able to reach them. Instead,
    /// dropping this future cancels the child token and the loop shuts
    /// itself down.
    async fn run_loop<F, Fut>(
        &self,
        cancellation_token: &CancellationToken,
        run: F,
    ) -> Result<(), Error>
    where
        F: FnOnce(Arc<slatedb::admin::Admin>, tokio_util::sync::CancellationToken) -> Fut,
        Fut: Future<Output = Result<(), slatedb::Error>> + Send + 'static,
    {
        if cancellation_token.is_cancelled() {
            return Ok(());
        }
        let token = cancellation_token.inner.child_token();
        let _stop_on_drop = token.clone().drop_guard();
        match runtime::spawn(run(self.inner.clone(), token)).await {
            Ok(result) => result.map_err(Into::into),
            Err(join) => Err(Error::Internal {
                message: format!("foreground loop task failed: {join}"),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::{AdminBuilder, DbBuilder};
    use crate::config::{FlushOptions, FlushType};
    use crate::object_store::ObjectStore;
    use crate::settings::Settings;
    use std::collections::HashMap;
    use std::time::Duration;

    fn memory_store() -> Arc<ObjectStore> {
        Arc::new(ObjectStore {
            inner: Arc::new(object_store::memory::InMemory::new()),
        })
    }

    async fn admin_over_new_db(path: &str) -> (Arc<Admin>, Arc<ObjectStore>) {
        let store = memory_store();
        let db = DbBuilder::new(path.to_owned(), store.clone())
            .build()
            .await
            .unwrap();
        db.close().await.unwrap();
        let admin = AdminBuilder::new(path.to_owned(), store.clone())
            .build()
            .unwrap();
        (admin, store)
    }

    #[tokio::test]
    async fn run_gc_returns_when_its_token_is_already_cancelled() {
        let (admin, _) = admin_over_new_db("admin-run-gc-cancelled").await;
        let token = CancellationToken::new();
        token.cancel();
        admin.run_gc(token, None).await.unwrap();
    }

    #[tokio::test]
    async fn run_compactor_returns_when_its_token_is_already_cancelled() {
        let (admin, _) = admin_over_new_db("admin-run-compactor-cancelled").await;
        let token = CancellationToken::new();
        token.cancel();
        admin.run_compactor(token, None).await.unwrap();
    }

    #[tokio::test]
    async fn run_compaction_worker_returns_when_its_token_is_already_cancelled() {
        let (admin, _) = admin_over_new_db("admin-run-worker-cancelled").await;
        let token = CancellationToken::new();
        token.cancel();
        admin.run_compaction_worker(token, None).await.unwrap();
    }

    #[tokio::test]
    async fn run_gc_stops_when_cancelled_from_another_task() {
        let (admin, _) = admin_over_new_db("admin-run-gc-cancel-later").await;
        let token = CancellationToken::new();
        let stopper = token.clone();
        let stop = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            stopper.cancel();
        });
        tokio::time::timeout(Duration::from_secs(10), admin.run_gc(token, None))
            .await
            .expect("run_gc must return once its token is cancelled")
            .unwrap();
        stop.await.unwrap();
    }

    /// Dropping a loop's future, as a cancelled foreign task does, cancels the
    /// token the loop watches while the loop itself runs on to shut down; a
    /// loop dropped mid-poll would never reach its `stop()`.
    #[tokio::test]
    async fn dropping_a_loop_future_cancels_its_token_and_lets_it_finish() {
        let (admin, _) = admin_over_new_db("admin-run-loop-dropped").await;
        let token = CancellationToken::new();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let running = tokio::spawn({
            let admin = admin.clone();
            let token = token.clone();
            async move {
                admin
                    .run_loop(&token, move |_, loop_token| async move {
                        started_tx.send(()).unwrap();
                        loop_token.cancelled().await;
                        finished_tx.send(()).unwrap();
                        Ok(())
                    })
                    .await
            }
        });
        started_rx.await.unwrap();
        running.abort();
        assert!(running.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(5), finished_rx)
            .await
            .expect("the loop never saw its token cancelled")
            .expect("the loop was dropped before it could shut down");
        assert!(
            !token.is_cancelled(),
            "only the loop's child token is cancelled"
        );
    }

    /// Two L0 SSTs under a database that runs no compactor of its own: below
    /// the scheduler's default minimum of four sources, so only a compactor
    /// told to accept two has anything to schedule.
    async fn admin_over_two_l0s(path: &str) -> Arc<Admin> {
        let store = memory_store();
        let settings = Settings::with_defaults();
        settings
            .set("compactor_options".to_owned(), "null".to_owned())
            .unwrap();
        let builder = DbBuilder::new(path.to_owned(), store.clone());
        builder.with_settings(settings).unwrap();
        let db = builder.build().await.unwrap();
        for i in 0..2u8 {
            db.put(vec![i], vec![i]).await.unwrap();
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await
            .unwrap();
        }
        db.close().await.unwrap();
        AdminBuilder::new(path.to_owned(), store).build().unwrap()
    }

    /// The compactor schedules a compaction over two L0 SSTs only because the
    /// options it was given lower the scheduler's minimum; a loop that fell
    /// back to the engine's defaults would schedule nothing.
    #[tokio::test]
    async fn run_compactor_uses_the_options_it_is_given() {
        let admin = admin_over_two_l0s("admin-run-compactor-options").await;
        let token = CancellationToken::new();
        let compactor = tokio::spawn({
            let admin = admin.clone();
            let token = token.clone();
            async move {
                admin
                    .run_compactor(
                        token,
                        Some(CompactorOptions {
                            poll_interval_ms: 50,
                            scheduler_options: HashMap::from([(
                                "min_compaction_sources".to_owned(),
                                "2".to_owned(),
                            )]),
                            worker: None,
                            ..CompactorOptions::default()
                        }),
                    )
                    .await
            }
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let compactions = admin.read_compactions(None).await.unwrap();
            if compactions.is_some_and(|c| !c.recent_compactions.is_empty()) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the compactor scheduled nothing over two L0 SSTs"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        token.cancel();
        tokio::time::timeout(Duration::from_secs(10), compactor)
            .await
            .expect("run_compactor must return once its token is cancelled")
            .unwrap()
            .unwrap();
    }
}
