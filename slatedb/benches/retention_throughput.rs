// our microbenchmarks use pprof, but it doesn't work on windows
#![cfg(not(windows))]

//! Measures flush and compaction throughput for keys with one version.
//!
//! Each iteration loads the rows into eight L0 SSTs with interleaved key ranges.
//!
//! - `flush` times the eight explicit memtable flushes.
//! - `compaction` times one compaction that merges the eight L0 SSTs into one sorted run. The
//!   time includes compactor startup and manifest polling at 5 ms intervals.
//!
//! Data loading and WAL flushes are outside the timers. A full scan checks the flush and
//! compaction output once before Criterion starts.
//!
//! Run with: cargo bench -p slatedb --bench retention_throughput

use std::sync::Arc;
use std::time::Duration;

use criterion::{criterion_group, criterion_main, Criterion, SamplingMode, Throughput};
use object_store::memory::InMemory;
use object_store::ObjectStore;
use pprof::criterion::{Output, PProfProfiler};
use slatedb::admin::Admin;
use slatedb::config::{
    CompactionWorkerOptions, CompactorOptions, FlushOptions, FlushType, ScanOptions,
    SizeTieredCompactionSchedulerOptions,
};
use slatedb::{CompactorBuilder, Db, DbReader, Settings, SstBlockSize, WriteBatch};
use slatedb_common::clock::{DefaultSystemClock, SystemClock};
use tokio::runtime::Runtime;

const PATH: &str = "/retention_throughput";
const SOURCES: u64 = 8;
const ROWS: u64 = 200_000;

fn key(index: u64) -> [u8; 20] {
    let mut key = [0; 20];
    key[12..].copy_from_slice(&index.to_be_bytes());
    key
}

fn value(index: u64) -> [u8; 12] {
    let mut mixed = index.wrapping_add(0x9e3779b97f4a7c15);
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d049bb133111eb);
    mixed ^= mixed >> 31;
    let mut value = [0; 12];
    value[..8].copy_from_slice(&mixed.to_be_bytes());
    value[8..].copy_from_slice(&(mixed as u32).to_be_bytes());
    value
}

fn elapsed_since(clock: &DefaultSystemClock, start: chrono::DateTime<chrono::Utc>) -> Duration {
    clock
        .now()
        .signed_duration_since(start)
        .to_std()
        .expect("clock moved backwards")
}

fn settings() -> Settings {
    Settings {
        compactor_options: None,
        garbage_collector_options: None,
        // Keep all rows in the memtable until the benchmark flushes them.
        l0_sst_size_bytes: 128 * 1024 * 1024,
        max_unflushed_bytes: 256 * 1024 * 1024,
        max_wal_flushes_before_l0_flush: u64::MAX,
        l0_max_ssts: 32,
        l0_max_ssts_per_key: 32,
        min_filter_keys: u32::MAX,
        ..Settings::default()
    }
}

/// Loads the rows into eight L0 SSTs and returns the time spent in memtable flushes.
async fn load_l0(store: Arc<dyn ObjectStore>, clock: &DefaultSystemClock) -> Duration {
    let db = Db::builder(PATH, store)
        .with_settings(settings())
        .with_sst_block_size(SstBlockSize::Block16Kib)
        .with_db_cache_disabled()
        .with_seed(42)
        .build()
        .await
        .expect("failed to build db");
    let mut flush_time = Duration::ZERO;
    for source in 0..SOURCES {
        let mut batch = WriteBatch::new();
        for offset in 0..ROWS / SOURCES {
            // Interleave the key ranges so compaction must merge all sources.
            let index = offset * SOURCES + source;
            batch.put(key(index), value(index));
        }
        db.write(batch).await.expect("write failed");
        // Flush the WAL outside the timer.
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::Wal,
        })
        .await
        .expect("WAL flush failed");
        let start = clock.now();
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .expect("memtable flush failed");
        flush_time += elapsed_since(clock, start);
        assert_eq!(db.manifest().l0().len(), (source + 1) as usize);
    }
    db.close().await.expect("close failed");
    flush_time
}

/// Compacts the eight L0 SSTs into one sorted run and returns the time until the manifest
/// shows the result.
async fn compact(store: Arc<dyn ObjectStore>, clock: &DefaultSystemClock) -> Duration {
    let compactor = CompactorBuilder::new(PATH, store.clone())
        .with_options(CompactorOptions {
            poll_interval: Duration::from_millis(5),
            commit_compacted_interval: Duration::from_millis(5),
            max_concurrent_compactions: 1,
            scheduler_options: SizeTieredCompactionSchedulerOptions {
                min_compaction_sources: SOURCES as usize,
                max_compaction_sources: SOURCES as usize,
                ..Default::default()
            }
            .into(),
            worker: Some(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(5),
                max_concurrent_compactions: 1,
                max_subcompactions: 1,
                max_sst_size: 1024 * 1024 * 1024,
                min_filter_keys: u32::MAX,
                ..Default::default()
            }),
            ..Default::default()
        })
        .with_sst_block_size(SstBlockSize::Block16Kib)
        .with_seed(42)
        .build();
    let admin = Admin::builder(PATH, store).build();
    let runner = compactor.clone();
    let start = clock.now();
    let task = tokio::spawn(async move { runner.run().await });
    let compaction_time = loop {
        let manifest = admin
            .read_manifest(None)
            .await
            .expect("failed to read manifest")
            .expect("manifest not found");
        let elapsed = elapsed_since(clock, start);
        if manifest.l0().is_empty() && manifest.compacted().len() == 1 {
            break elapsed;
        }
        assert!(elapsed < Duration::from_secs(120), "compaction timed out");
        clock.sleep(Duration::from_millis(5)).await;
    };
    compactor.stop().await.expect("failed to stop compactor");
    task.await
        .expect("compactor task panicked")
        .expect("compactor failed");
    compaction_time
}

/// Checks that a full scan returns every row once, with the expected value.
async fn verify(store: Arc<dyn ObjectStore>) {
    let reader = DbReader::builder(PATH, store)
        .with_db_cache_disabled()
        .build()
        .await
        .expect("failed to build reader");
    let mut iter = reader
        .scan_with_options(.., &ScanOptions::new().with_read_ahead_bytes(65536))
        .await
        .expect("scan failed");
    for index in 0..ROWS {
        let entry = iter
            .next()
            .await
            .expect("iterator next failed")
            .expect("expected a stored row");
        assert_eq!(entry.key.as_ref(), key(index));
        assert_eq!(entry.value.as_ref(), value(index));
    }
    assert!(iter.next().await.expect("iterator next failed").is_none());
    drop(iter);
    reader.close().await.expect("close failed");
}

fn bench_retention_throughput(c: &mut Criterion) {
    let runtime = Runtime::new().expect("failed to create runtime");
    let clock = DefaultSystemClock::new();
    let clock = &clock;

    runtime.block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        load_l0(store.clone(), clock).await;
        verify(store.clone()).await;
        compact(store.clone(), clock).await;
        verify(store).await;
    });

    let mut group = c.benchmark_group("retention_throughput");
    group.throughput(Throughput::Elements(ROWS));
    // Each iteration loads new data, so use few, flat samples.
    group.sample_size(10);
    group.sampling_mode(SamplingMode::Flat);

    group.bench_function("flush", |b| {
        b.to_async(&runtime).iter_custom(|iters| async move {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                total += load_l0(Arc::new(InMemory::new()), clock).await;
            }
            total
        });
    });

    group.bench_function("compaction", |b| {
        b.to_async(&runtime).iter_custom(|iters| async move {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                load_l0(store.clone(), clock).await;
                total += compact(store, clock).await;
            }
            total
        });
    });

    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        // This only runs when `--profile-time <num_seconds>` is set
        .with_profiler(PProfProfiler::new(100, Output::Protobuf));
    targets = bench_retention_throughput
}

criterion_main!(benches);
