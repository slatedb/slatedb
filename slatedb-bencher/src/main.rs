#![allow(clippy::result_large_err)]

use crate::args::BencherArgs;
use args::{
    BencherCommands, BenchmarkCompactionArgs, BenchmarkDbArgs, BenchmarkScanArgs,
    BenchmarkTransactionArgs, CompactionSubcommands, KeyGeneratorSupplier,
};
use bytes::Bytes;
use clap::Parser;
use db::DbBench;
use futures::StreamExt;
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::Error as ObjectStoreError;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::PutPayload;
use object_store::PutResult;
use slatedb::admin;
use slatedb::compaction_execute_bench::CompactionExecuteBench;
use slatedb::config::WriteOptions;
use slatedb::db_cache::DbCache;
use slatedb::Db;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info, warn};
use tracing_subscriber::fmt::format::FmtSpan;
use tracing_subscriber::EnvFilter;
use transactions::TransactionBench;

mod args;
pub mod db;
mod scan;
pub mod stats;
pub mod system_monitor;
pub mod transactions;

const CLEANUP_NAME: &str = ".clean_benchmark_data";

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE)
        .with_test_writer()
        .init();

    let args = BencherArgs::parse();
    let path = Path::from(args.path);
    let object_store = admin::load_object_store_from_env(args.env_file)?;

    // Start system monitoring in background
    let mut monitor = system_monitor::SystemMonitor::new(Some(tokio::runtime::Handle::current()));
    monitor.start();

    if args.clean {
        create_cleanup_lock(object_store.clone(), &path).await?;
    }

    let benchmark_result = match args.command {
        BencherCommands::Db(subcommand_args) => {
            exec_benchmark_db(path.clone(), object_store.clone(), subcommand_args).await;
            Ok(())
        }
        BencherCommands::Scan(subcommand_args) => {
            exec_benchmark_scan(path.clone(), object_store.clone(), subcommand_args).await
        }
        BencherCommands::Compaction(subcommand_args) => {
            exec_benchmark_compaction(path.clone(), object_store.clone(), subcommand_args).await;
            Ok(())
        }
        BencherCommands::Transaction(subcommand_args) => {
            exec_benchmark_transaction(path.clone(), object_store.clone(), subcommand_args).await;
            Ok(())
        }
    };

    monitor.stop();

    if args.clean {
        cleanup_data(object_store, &path).await?;
    }

    benchmark_result
}

async fn exec_benchmark_scan(
    path: Path,
    object_store: Arc<dyn ObjectStore>,
    args: BenchmarkScanArgs,
) -> Result<(), Box<dyn Error>> {
    let (mut config, db_cache) = args.db_args.config().await?;
    config.compactor_options = None;
    let mut builder = Db::builder(path, object_store).with_settings(config);
    if let Some(cache) = db_cache {
        builder = builder.with_db_cache(cache, 0);
    }
    let db = Arc::new(builder.build().await?);
    let result = scan::run(db.clone(), args).await;
    let close_result = db.close().await;
    result?;
    close_result?;
    Ok(())
}

async fn exec_benchmark_db(path: Path, object_store: Arc<dyn ObjectStore>, args: BenchmarkDbArgs) {
    let (mut config, db_cache) = args.db_args.config().await.unwrap();
    if args.no_compactor {
        config.compactor_options = None;
    }
    let write_options = WriteOptions::default();

    let mut builder = Db::builder(path.clone(), object_store.clone()).with_settings(config);

    if let Some(db_cache) = &db_cache {
        builder = builder.with_db_cache(db_cache.clone(), 0);
    }

    let db = Arc::new(builder.build().await.unwrap());
    let bencher = DbBench::new(
        args.key_gen_supplier(),
        args.val_len,
        write_options,
        args.await_durable,
        args.concurrency,
        args.num_rows,
        args.duration.map(|d| Duration::from_secs(d as u64)),
        args.put_percentage,
        args.get_hit_percentage,
        db.clone(),
    );
    bencher.run().await;

    db.close().await.expect("failed to close db");
    // `Db::close` does not close a cache passed to the builder.
    if let Some(db_cache) = db_cache {
        db_cache.close().await.expect("failed to close db cache");
    }
}

async fn exec_benchmark_compaction(
    path: Path,
    object_store: Arc<dyn ObjectStore>,
    args: BenchmarkCompactionArgs,
) {
    let compaction_execute_bench = CompactionExecuteBench::new(path, object_store);
    match args.subcommand {
        CompactionSubcommands::Load(load_args) => {
            compaction_execute_bench
                .run_load(
                    load_args.num_ssts,
                    load_args.sst_bytes,
                    load_args.key_bytes,
                    load_args.val_bytes,
                    load_args.compression_codec,
                )
                .await
                .expect("failed to run load");
        }
        CompactionSubcommands::Run(run_args) => {
            compaction_execute_bench
                .run_bench(
                    run_args.num_ssts,
                    run_args.compaction_sources,
                    run_args.compaction_destination,
                    run_args.compression_codec,
                )
                .await
                .expect("failed to run bench");
        }
        CompactionSubcommands::Clear(clear_args) => {
            compaction_execute_bench
                .run_clear(clear_args.num_ssts)
                .await
                .expect("failed to run clear");
        }
    }
}

async fn exec_benchmark_transaction(
    path: Path,
    object_store: Arc<dyn ObjectStore>,
    args: BenchmarkTransactionArgs,
) {
    let (config, db_cache) = args.db_args.config().await.unwrap();
    let write_options = WriteOptions::default();

    let mut builder = Db::builder(path.clone(), object_store.clone()).with_settings(config);

    if let Some(db_cache) = &db_cache {
        builder = builder.with_db_cache(db_cache.clone(), 0);
    }

    let db = Arc::new(builder.build().await.unwrap());

    let bencher = TransactionBench::new(
        args.key_gen_supplier(),
        args.val_len,
        write_options,
        args.await_durable,
        args.concurrency,
        args.duration.map(|d| Duration::from_secs(d as u64)),
        args.transaction_size,
        args.abort_percentage,
        args.use_write_batch,
        args.isolation_level,
        db.clone(),
    );
    bencher.run().await;

    db.close().await.expect("failed to close db");
    // `Db::close` does not close a cache passed to the builder.
    if let Some(db_cache) = db_cache {
        db_cache.close().await.expect("failed to close db cache");
    }
}

/// Creates a lock file that's used as a signal to clean up test data.
async fn create_cleanup_lock(
    object_store: Arc<dyn ObjectStore>,
    path: &Path,
) -> Result<PutResult, ObjectStoreError> {
    if (object_store.list(Some(path)).next().await.transpose()?).is_some() {
        warn!("path is not empty but `--clean` is set. failing since cleanup could cause data loss. [path={}]", path);
        return Err(ObjectStoreError::Generic {
            store: "local",
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("path {} is not empty", path),
            )),
        });
    }

    let temp_path = path.clone().join(CLEANUP_NAME);
    info!("creating cleanup lock file [path={}]", temp_path);
    object_store
        .put(
            &temp_path,
            PutPayload::from_bytes(Bytes::from(format!("{}", chrono::Utc::now()))),
        )
        .await
}

/// Cleans up test data if a temporary lock file exists.
async fn cleanup_data(
    object_store: Arc<dyn ObjectStore>,
    path: &Path,
) -> Result<(), Box<dyn Error>> {
    let temp_path = path.clone().join(CLEANUP_NAME);
    if object_store.head(&temp_path).await.is_ok() {
        info!("cleaning up test data [path={}]", path);
        if let Err(e) = delete_objects_with_prefix(object_store.clone(), Some(path)).await {
            error!("error cleaning up test data [path={}, error={}]", path, e);
        }
    } else {
        warn!(
            "cleanup lock file not found. skipping cleanup to prevent data corruption. [path={}]",
            temp_path
        );
    }
    Ok(())
}

/// Deletes all objects with the specified prefix. This includes all
/// "subdirectories" objects, since object stores are not hierarchical.
async fn delete_objects_with_prefix(
    object_store: Arc<dyn ObjectStore>,
    maybe_prefix: Option<&Path>,
) -> Result<(), Box<dyn Error>> {
    let stream = object_store
        .list(maybe_prefix)
        .map_ok(|m| m.location)
        .boxed();
    object_store
        .delete_stream(stream)
        .try_collect::<Vec<Path>>()
        .await
        .map(|_| ())
        .map_err(|e| e.into())
}
