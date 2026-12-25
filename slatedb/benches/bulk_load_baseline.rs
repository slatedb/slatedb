// our microbenchmarks use pprof, but it doesn't work on windows
#![cfg(not(windows))]

//! Measures manifest growth and the ordinary write baseline for bulk loading.
//!
//! Run with `cargo bench -p slatedb --bench bulk_load_baseline` and the
//! `bench-internal,wal_disable,lz4,zstd` features.

use std::{
    cell::OnceCell,
    fmt::Arguments,
    io::{stderr, Write},
    sync::Arc,
    time::Duration,
};

use criterion::{
    black_box, criterion_group, criterion_main, BenchmarkId, Criterion, SamplingMode, Throughput,
};
use object_store::{memory::InMemory, ObjectStore};
use pprof::criterion::{Output, PProfProfiler};
use rand::seq::SliceRandom;
use slatedb::{
    admin::Admin,
    config::{
        CompactionWorkerOptions, CompactorOptions, CompressionCodec, FlushOptions, FlushType,
        Settings, SizeTieredCompactionSchedulerOptions,
    },
    manifest_benches::ManifestFixture,
    Db, DbRand, SstBlockSize, WriteBatch,
};
use slatedb_common::{
    clock::{DefaultSystemClock, SystemClock},
    utils::timeout,
};
use sysinfo::{get_current_pid, ProcessesToUpdate, System};
use tokio::runtime::Runtime;

const VIEWS_PER_PUBLICATION: usize = 1_000;
const BATCH_ROWS: usize = 4_096;
const ROWS: usize = 8_000_000;
const COMPACTION_SOURCES: usize = 8;
const L0_BACKLOG: usize = 4;
const COMPACTION_POLL_INTERVAL: Duration = Duration::from_millis(10);

fn report_line(line: Arguments<'_>) {
    writeln!(stderr().lock(), "{line}").expect("write benchmark result");
}

fn measure_manifest_traffic() {
    let mut fixture = ManifestFixture::new();
    let mut uploaded_1k = 0;
    let mut uploaded_10k = 0;
    for step in 1..=100 {
        fixture.append(VIEWS_PER_PUBLICATION);
        let encoded = fixture.encode();
        uploaded_1k += encoded.len();
        if step % 10 == 0 {
            uploaded_10k += encoded.len();
        }
        if ![1, 10, 100].contains(&step) {
            continue;
        }

        let views = step * VIEWS_PER_PUBLICATION;
        // Include a final partial batch when measuring the 10,000-view policy.
        let uploaded_10k = uploaded_10k + if step % 10 == 0 { 0 } else { encoded.len() };
        report_line(format_args!(
            concat!(
                "views={views} encoded_bytes={} ",
                "estimated_upload_1k_bytes={uploaded_1k} estimated_upload_10k_bytes={uploaded_10k}"
            ),
            encoded.len(),
            views = views,
            uploaded_1k = uploaded_1k,
            uploaded_10k = uploaded_10k,
        ));
    }
}

fn bench_manifest(c: &mut Criterion) {
    let mut group = c.benchmark_group("manifest_growth");
    for views in [1_000, 10_000, 100_000] {
        group.throughput(Throughput::Elements(views as u64));
        let fixture = OnceCell::new();
        let fixture = || {
            fixture.get_or_init(|| {
                let mut fixture = ManifestFixture::new();
                fixture.append(views);
                fixture
            })
        };
        group.bench_function(BenchmarkId::new("encode", views), |b| {
            let fixture = fixture();
            b.iter(|| black_box(fixture.encode()));
        });
        group.bench_function(BenchmarkId::new("decode", views), |b| {
            let encoded = fixture().encode();
            assert_eq!(ManifestFixture::decode(&encoded).view_count(), views);
            b.iter_with_large_drop(|| black_box(ManifestFixture::decode(&encoded)));
        });
    }
    group.finish();
}

fn measure_decode_rss(views: usize) {
    let mut fixture = ManifestFixture::new();
    fixture.append(views);
    let encoded = fixture.encode();
    let pid = get_current_pid().expect("find benchmark process");
    let mut system = System::new();
    let mut resident_bytes = || {
        system.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
        system
            .process(pid)
            .expect("read benchmark process")
            .memory()
    };
    let copies = (100_000 / views).max(8);
    let before = resident_bytes();
    let decoded: Vec<_> = (0..copies)
        .map(|_| ManifestFixture::decode(&encoded))
        .collect();
    let after = resident_bytes();
    black_box(decoded);
    report_line(format_args!(
        "views={views} copies={copies} rss_delta_bytes={}",
        after as i64 - before as i64,
    ));
}

fn key(index: u64) -> [u8; 20] {
    let mut key = [b'k'; 20];
    key[12..].copy_from_slice(&index.to_be_bytes());
    key
}

fn value(index: u64) -> [u8; 12] {
    let mut value = [0; 12];
    value[..8].copy_from_slice(&index.wrapping_mul(0x9e3779b97f4a7c15).to_be_bytes());
    value[8..].copy_from_slice(&(index as u32).to_be_bytes());
    value
}

async fn ordinary_writes(keys: &[u64], label: &str, report: bool) -> Duration {
    let clock = Arc::new(DefaultSystemClock::new());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = "bulk-load-baseline";
    let settings = Settings {
        compactor_options: None,
        garbage_collector_options: None,
        l0_sst_size_bytes: 16 * 1024 * 1024,
        max_unflushed_bytes: 64 * 1024 * 1024,
        l0_max_ssts: 16,
        min_filter_keys: u32::MAX,
        compression_codec: Some(CompressionCodec::Lz4),
        ..Settings::default()
    };
    let db = Db::builder(path, store.clone())
        .with_settings(Settings {
            wal_enabled: false,
            compactor_options: Some(CompactorOptions {
                poll_interval: COMPACTION_POLL_INTERVAL,
                commit_compacted_interval: COMPACTION_POLL_INTERVAL,
                max_concurrent_compactions: 2,
                scheduler_options: SizeTieredCompactionSchedulerOptions {
                    min_compaction_sources: COMPACTION_SOURCES,
                    max_compaction_sources: COMPACTION_SOURCES,
                    ..Default::default()
                }
                .into(),
                worker: Some(CompactionWorkerOptions {
                    compactions_poll_interval: COMPACTION_POLL_INTERVAL,
                    max_concurrent_compactions: 2,
                    max_subcompactions: 2,
                    min_filter_keys: u32::MAX,
                    compression_codec: Some(CompressionCodec::Zstd),
                    ..Default::default()
                }),
                ..CompactorOptions::default()
            }),
            ..settings.clone()
        })
        .with_sst_block_size(SstBlockSize::Block16Kib)
        .with_db_cache_disabled()
        .build()
        .await
        .expect("open database");
    // `DbBuilder::new` creates the default caches before they are disabled. Keep that out of the
    // timers.
    let reopen = Db::builder(path, store.clone())
        .with_settings(settings)
        .with_sst_block_size(SstBlockSize::Block16Kib)
        .with_db_cache_disabled();

    let admin = Admin::builder(path, store).build();
    let start = clock.now();
    timeout(
        clock.clone(),
        Duration::from_secs(120),
        || "load timed out",
        async {
            let last_batch = keys.len().div_ceil(BATCH_ROWS) - 1;
            for (index, chunk) in keys.chunks(BATCH_ROWS).enumerate() {
                if index == last_batch {
                    let manifest = admin
                        .read_manifest(None)
                        .await
                        .expect("read latest manifest")
                        .expect("latest manifest exists");
                    assert!(
                        manifest.last_compacted_l0_sst_view_id().is_some(),
                        "expected compaction before the last batch"
                    );
                }
                let mut batch = WriteBatch::new();
                for &index in chunk {
                    batch.put(key(index), value(index));
                }
                db.write(batch).await.expect("write batch");
            }
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await
            .expect("flush memtable");
            Ok(())
        },
    )
    .await
    .expect("load and flush input");
    let load_end = clock.now();

    let l0_remaining = timeout(
        clock.clone(),
        Duration::from_secs(120),
        || "L0 did not catch up",
        async {
            loop {
                let manifest = admin
                    .read_manifest(None)
                    .await
                    .expect("read latest manifest")
                    .expect("latest manifest exists");
                let l0 = manifest.l0().len();
                if l0 < COMPACTION_SOURCES {
                    return Ok(l0);
                }
                clock.sleep(COMPACTION_POLL_INTERVAL).await;
            }
        },
    )
    .await
    .expect("wait for L0 compaction");
    // RFC 0036 compares both load paths with the same L0 backlog.
    assert_eq!(l0_remaining, L0_BACKLOG, "L0 backlog at handoff");
    let close_start = clock.now();
    db.close().await.expect("close database");
    drop(db);

    let reopen_start = clock.now();
    let db = reopen.build().await.expect("reopen database");
    let write = db.put(b"resumed", b"yes").await.expect("resume writes");
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::Wal,
    })
    .await
    .expect("flush WAL");
    write.await_durable().await.expect("resume durable writes");
    let end = clock.now();
    if report {
        for index in [0, ROWS as u64 / 2, ROWS as u64 - 1] {
            let stored = db.get(key(index)).await.expect("read bulk-loaded key");
            assert_eq!(stored.as_deref(), Some(value(index).as_slice()));
        }
        report_line(format_args!(
            concat!(
                "input={} rows={} load_and_flush_us={} compaction_catchup_us={} l0_remaining={} ",
                "close_us={} reopen_and_write_us={} total_us={}"
            ),
            label,
            ROWS,
            (load_end - start).num_microseconds().expect("load time"),
            (close_start - load_end)
                .num_microseconds()
                .expect("catch-up time"),
            l0_remaining,
            (reopen_start - close_start)
                .num_microseconds()
                .expect("close time"),
            (end - reopen_start)
                .num_microseconds()
                .expect("reopen time"),
            (end - start).num_microseconds().expect("workload time"),
        ));
    }
    db.close().await.expect("close database");
    (end - start).to_std().expect("workload time")
}

fn input_keys(shuffle: bool) -> Vec<u64> {
    let mut keys: Vec<_> = (0..ROWS as u64).collect();
    if shuffle {
        keys.shuffle(&mut *DbRand::new(36).rng());
    }
    keys
}

fn bench_ordinary_writes(c: &mut Criterion) {
    let runtime = OnceCell::new();
    let shuffled = OnceCell::new();
    let mut group = c.benchmark_group("ordinary_writes");
    group.throughput(Throughput::Elements(ROWS as u64));
    group.bench_function("sort_keys", |b| {
        let shuffled = shuffled.get_or_init(|| input_keys(true));
        b.iter_batched(
            || shuffled.clone(),
            |mut keys| {
                keys.sort_unstable();
                black_box(keys)
            },
            criterion::BatchSize::LargeInput,
        );
    });
    group.sampling_mode(SamplingMode::Flat);
    let sorted = OnceCell::new();
    for (label, input) in [("sorted", &sorted), ("shuffled", &shuffled)] {
        group.bench_function(label, |b| {
            let keys = input.get_or_init(|| input_keys(label == "shuffled"));
            let runtime = runtime.get_or_init(|| Runtime::new().expect("create runtime"));
            b.to_async(runtime).iter_custom(|iters| async move {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    total += ordinary_writes(keys, label, false).await;
                }
                total
            });
        });
    }
    group.finish();
}

fn measure_phases() {
    let runtime = Runtime::new().expect("create runtime");
    let inputs = [
        ("sorted", input_keys(false)),
        ("shuffled", input_keys(true)),
    ];
    for _ in 0..5 {
        for (label, keys) in &inputs {
            #[allow(clippy::disallowed_methods)]
            runtime.block_on(ordinary_writes(keys, label, true));
        }
    }
}

fn baseline(c: &mut Criterion) {
    if std::env::var("BULK_LOAD_PHASES").as_deref() == Ok("1") {
        measure_manifest_traffic();
        measure_phases();
        return;
    }
    match std::env::var("BULK_LOAD_RSS").as_deref() {
        Ok(label @ ("sorted" | "shuffled")) => {
            let keys = input_keys(label == "shuffled");
            #[allow(clippy::disallowed_methods)]
            Runtime::new()
                .expect("create runtime")
                .block_on(ordinary_writes(&keys, label, true));
        }
        Ok(size) => {
            let views = size.parse().expect("parse L0 view count");
            assert!([1_000, 10_000, 100_000].contains(&views));
            measure_decode_rss(views);
        }
        Err(_) => {
            bench_manifest(c);
            bench_ordinary_writes(c);
        }
    }
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(10)
        .with_profiler(PProfProfiler::new(100, Output::Protobuf));
    targets = baseline
}
criterion_main!(benches);
