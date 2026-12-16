// our microbenchmarks use pprof, but it doesn't work on windows
#![cfg(not(windows))]

//! Measures manifest growth and the ordinary write baseline for bulk loading.

use std::{
    fmt::Arguments,
    io::{stderr, Write},
    sync::Arc,
    time::Duration,
};

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use object_store::{memory::InMemory, ObjectStore};
use pprof::criterion::{Output, PProfProfiler};
use rand::seq::SliceRandom;
use slatedb::{
    admin::Admin,
    config::{
        CompactionWorkerOptions, CompactorOptions, FlushOptions, FlushType, Settings,
        SizeTieredCompactionSchedulerOptions,
    },
    manifest_benches::ManifestFixture,
    Db, DbRand, WriteBatch,
};
use slatedb_common::{
    clock::{DefaultSystemClock, SystemClock},
    utils::timeout,
};
use sysinfo::{get_current_pid, ProcessesToUpdate, System};
use tokio::runtime::Runtime;
use tokio_util::sync::CancellationToken;

const VIEWS_PER_PUBLICATION: usize = 1_000;
const BATCH_ROWS: usize = 1_024;
const ROWS: usize = 16_000;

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
            "views={views} encoded_bytes={} upload_1k={uploaded_1k} upload_10k={uploaded_10k}",
            encoded.len(),
        ));
    }
}

fn bench_manifest(c: &mut Criterion) {
    let mut group = c.benchmark_group("manifest_growth");
    for views in [1_000, 10_000, 100_000] {
        group.throughput(Throughput::Elements(views as u64));
        let fixture = std::cell::OnceCell::new();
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

fn elapsed_us(clock: &DefaultSystemClock, start: chrono::DateTime<chrono::Utc>) -> i64 {
    (clock.now() - start)
        .num_microseconds()
        .expect("elapsed time")
}

async fn ordinary_writes(keys: &[u64], flushes: usize, label: &str, report: bool) -> Duration {
    let clock = Arc::new(DefaultSystemClock::new());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = "bulk-load-baseline";
    let settings = Settings {
        compactor_options: None,
        l0_max_ssts: flushes + 1,
        l0_max_ssts_per_key: flushes + 1,
        ..Settings::default()
    };
    let db = Db::builder(path, store.clone())
        .with_settings(settings.clone())
        .build()
        .await
        .expect("open database");

    let start = clock.now();
    let value = [b'v'; 128];
    for flush in keys.chunks_exact(keys.len() / flushes) {
        for chunk in flush.chunks(BATCH_ROWS) {
            let mut batch = WriteBatch::new();
            for key in chunk {
                batch.put(key.to_be_bytes(), value);
            }
            db.write(batch).await.expect("write batch");
        }
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .expect("flush memtable");
    }
    let handoff_start = clock.now();
    let write_elapsed = (handoff_start - start)
        .num_microseconds()
        .expect("write time");
    db.close().await.expect("close database");
    let close_elapsed = elapsed_us(&clock, handoff_start);
    let admin = Admin::builder(path, store.clone()).build();
    let initial = admin
        .read_manifest(None)
        .await
        .expect("read latest manifest")
        .expect("latest manifest exists");
    assert_eq!(initial.l0().len(), flushes);

    let compact_start = clock.now();
    let stop = CancellationToken::new();
    let compactor = admin.run_compactor_with_options(
        stop.clone(),
        CompactorOptions {
            poll_interval: Duration::from_millis(1),
            commit_compacted_interval: Duration::from_millis(1),
            scheduler_options: SizeTieredCompactionSchedulerOptions {
                min_compaction_sources: 2,
                ..Default::default()
            }
            .into(),
            worker: Some(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(1),
                ..CompactionWorkerOptions::default()
            }),
            ..CompactorOptions::default()
        },
    );
    let drain = async {
        timeout(
            clock.clone(),
            Duration::from_secs(90),
            || "L0 did not drain",
            async {
                loop {
                    let manifest = admin
                        .read_manifest(None)
                        .await
                        .expect("read latest manifest")
                        .expect("latest manifest exists");
                    if manifest.l0().is_empty() {
                        return Ok(());
                    }
                    clock.sleep(Duration::from_millis(1)).await;
                }
            },
        )
        .await
        .expect("compactor did not drain L0");
        stop.cancel();
    };
    let (compactor, ()) = tokio::join!(compactor, drain);
    compactor.expect("run compactor");
    let compact_elapsed = elapsed_us(&clock, compact_start);

    let reopen_start = clock.now();
    let db = Db::builder(path, store)
        .with_settings(settings)
        .build()
        .await
        .expect("reopen database");
    assert!(db.manifest().l0().is_empty());
    let write = db.put(b"resumed", b"yes").await.expect("resume writes");
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::Wal,
    })
    .await
    .expect("flush WAL");
    write.await_durable().await.expect("resume durable writes");
    let end = clock.now();
    let handoff_elapsed = (end - handoff_start)
        .num_microseconds()
        .expect("handoff time");
    let reopen_elapsed = (end - reopen_start)
        .num_microseconds()
        .expect("reopen time");
    db.close().await.expect("close database");
    if report {
        report_line(format_args!(
            concat!(
                "input={} l0_views={} rows={} batch_and_flush_us={} close_us={} compact_us={} ",
                "reopen_and_write_us={} handoff_us={}"
            ),
            label,
            flushes,
            ROWS,
            write_elapsed,
            close_elapsed,
            compact_elapsed,
            reopen_elapsed,
            handoff_elapsed,
        ));
    }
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
    let runtime = Runtime::new().expect("create runtime");
    let shuffled = input_keys(true);
    let mut group = c.benchmark_group("ordinary_writes");
    group.throughput(Throughput::Elements(ROWS as u64));
    group.bench_function("sort_keys", |b| {
        b.iter_batched(
            || shuffled.clone(),
            |mut keys| {
                keys.sort_unstable();
                black_box(keys)
            },
            criterion::BatchSize::LargeInput,
        );
    });
    let inputs = [("sorted", input_keys(false)), ("shuffled", shuffled)];
    for (label, keys) in &inputs {
        for flushes in [4, 1000] {
            group.bench_function(BenchmarkId::new(*label, flushes), |b| {
                b.to_async(&runtime).iter_custom(|iters| async move {
                    let mut total = Duration::ZERO;
                    for _ in 0..iters {
                        total += ordinary_writes(keys, flushes, label, false).await;
                    }
                    total
                });
            });
        }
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
            for flushes in [4, 1000] {
                #[allow(clippy::disallowed_methods)]
                runtime.block_on(ordinary_writes(keys, flushes, label, true));
            }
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
                .block_on(ordinary_writes(&keys, 1000, label, true));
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
