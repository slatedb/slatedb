use std::{
    fmt::{Display, Formatter},
    path::{Path, PathBuf},
    sync::Arc,
};

use clap::{builder::PossibleValue, Args, Parser, Subcommand, ValueEnum};
use foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCacheBuilder, PsyncIoEngineConfig,
};
use slatedb::{
    config::{CompressionCodec, Settings},
    db_cache::{
        foyer::{FoyerCache, FoyerCacheOptions},
        foyer_hybrid::FoyerHybridCache,
        CachedEntry, DbCache,
    },
    Error, IsolationLevel,
};
use tracing::info;

use crate::db::{FixedSetKeyGenerator, KeyGenerator, RandomKeyGenerator};

#[derive(Parser, Clone)]
#[command(name = "bencher")]
#[command(version = "0.1.0")]
#[command(about = "A benchmark tool for SlateDB.")]
pub(crate) struct BencherArgs {
    #[arg(
        short,
        long,
        help = "A .env file to use to supply environment variables. `CLOUD_PROVIDER` must be set."
    )]
    pub(crate) env_file: Option<String>,

    #[arg(
        short,
        long,
        help = "The path in the object store to the root directory, starting from within the object store bucket.",
        default_value = "/slatedb-bencher"
    )]
    pub(crate) path: String,

    #[arg(
        long,
        help = "Clean up object storage files after the benchmark run completes",
        default_value_t = false
    )]
    pub(crate) clean: bool,

    #[command(subcommand)]
    pub(crate) command: BencherCommands,
}

#[derive(Subcommand, Clone)]
pub(crate) enum BencherCommands {
    Db(BenchmarkDbArgs),
    Scan(BenchmarkScanArgs),
    Compaction(BenchmarkCompactionArgs),
    Transaction(BenchmarkTransactionArgs),
}

#[derive(Args, Clone)]
#[command(about = "Benchmark forward range scans from random keys.")]
pub(crate) struct BenchmarkScanArgs {
    #[clap(flatten)]
    pub(crate) db_args: DbArgs,

    #[arg(long, help = "Stop starting scans after this many seconds.")]
    pub(crate) duration: Option<u32>,

    #[arg(long, help = "The total number of scans across all workers.")]
    pub(crate) num_scans: Option<u64>,

    #[arg(
        long,
        help = "The number of concurrent workers.",
        default_value_t = 4,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub(crate) concurrency: u32,

    #[arg(
        long,
        help = "The length of each random start key.",
        default_value_t = 16,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub(crate) key_len: u32,

    #[arg(
        long,
        help = "The maximum number of rows to read per scan.",
        default_value_t = 100,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub(crate) scan_length: u64,

    #[arg(
        long,
        help = "The target bytes per SST fetch. A value of 1 reads one block.",
        default_value_t = 1
    )]
    pub(crate) read_ahead_bytes: usize,

    #[arg(
        long,
        help = "The random seed for scan start keys.",
        default_value_t = 42
    )]
    pub(crate) seed: u64,
}

#[derive(Args, Clone)]
pub(crate) struct DbArgs {
    #[arg(
        long,
        help = "Optional path to load the configuration from. `Slatedb.toml` is used by default if this option is not present"
    )]
    db_options_path: Option<PathBuf>,

    #[arg(long, help = "The size in bytes of the block cache.")]
    pub(crate) block_cache_size: Option<u64>,

    #[arg(
        long,
        requires = "block_cache_size",
        help = "Local directory for a disk tier of the block cache. If set, the block cache is a Foyer hybrid cache with `block_cache_size` bytes in memory and `block_cache_disk_size` bytes on disk."
    )]
    pub(crate) block_cache_disk_dir: Option<PathBuf>,

    #[arg(
        long,
        help = "The size in bytes of the disk tier of the block cache. Foyer reserves this space on disk when the cache opens.",
        default_value_t = 1024 * 1024 * 1024
    )]
    pub(crate) block_cache_disk_size: u64,

    #[arg(long, help = "The size in bytes of the meta cache.")]
    pub(crate) meta_cache_size: Option<u64>,

    #[arg(
        long,
        help = "Use unified cache, we will use `block_cache_size` as unified cache size"
    )]
    pub(crate) unified_cache: bool,
}

impl DbArgs {
    /// Returns the settings and the cache that the arguments select.
    pub(crate) async fn config(&self) -> Result<(Settings, BenchCaches), Error> {
        let settings = if let Some(path) = &self.db_options_path {
            Settings::from_file(path)?
        } else {
            Settings::load()?
        };

        let block_cache = match (self.block_cache_size, &self.block_cache_disk_dir) {
            (Some(capacity), Some(dir)) => {
                Some(hybrid_cache(capacity, dir, self.block_cache_disk_size).await)
            }
            (Some(capacity), None) => Some(Arc::new(BenchCache::Foyer(FoyerCache::new_with_opts(
                FoyerCacheOptions {
                    max_capacity: capacity,
                    ..Default::default()
                },
            )))),
            (None, _) => None,
        };

        // If we use unified cache, we will increase `block_cache` reference count
        let meta_cache = if self.unified_cache {
            block_cache.clone()
        } else {
            self.meta_cache_size.map(|capacity| {
                Arc::new(BenchCache::Foyer(FoyerCache::new_with_opts(
                    FoyerCacheOptions {
                        max_capacity: capacity,
                        ..Default::default()
                    },
                )))
            })
        };
        let caches = BenchCaches {
            block: block_cache,
            meta: meta_cache,
        };

        Ok((settings, caches))
    }
}

/// Builds a Foyer hybrid cache with `memory_bytes` in memory and `disk_bytes`
/// on disk in `dir`.
async fn hybrid_cache(memory_bytes: u64, dir: &Path, disk_bytes: u64) -> Arc<BenchCache> {
    info!(dir = %dir.display(), memory_bytes, disk_bytes, "using hybrid block cache");
    let device = FsDeviceBuilder::new(dir)
        .with_capacity(disk_bytes as usize)
        .build()
        .expect("failed to build block cache disk device");
    let cache = HybridCacheBuilder::new()
        .with_name("slatedb_bencher_block_cache")
        .memory(memory_bytes as usize)
        .with_weighter(|_, v: &CachedEntry| v.size())
        .storage()
        .with_io_engine_config(PsyncIoEngineConfig::new())
        .with_engine_config(BlockEngineConfig::new(device))
        .build()
        .await
        .expect("failed to build hybrid block cache");
    Arc::new(BenchCache::Hybrid(FoyerHybridCache::new_with_cache(cache)))
}

/// The block and metadata caches that the arguments select. Both can be the same cache.
pub(crate) struct BenchCaches {
    pub(crate) block: Option<Arc<BenchCache>>,
    pub(crate) meta: Option<Arc<BenchCache>>,
}

impl BenchCaches {
    /// Closes each cache once.
    pub(crate) async fn close(&self) -> Result<(), Error> {
        if let Some(block) = &self.block {
            block.close().await?;
        }
        if let Some(meta) = &self.meta {
            if !self
                .block
                .as_ref()
                .is_some_and(|block| Arc::ptr_eq(block, meta))
            {
                meta.close().await?;
            }
        }
        Ok(())
    }
}

slatedb::db_cache_enum! {
    /// A block or metadata cache that the arguments select.
    pub(crate) enum BenchCache {
        Foyer(FoyerCache),
        Hybrid(FoyerHybridCache),
    }
}

#[derive(Args, Clone)]
#[command(about = "Benchmark a SlateDB database.")]
pub(crate) struct BenchmarkDbArgs {
    #[clap(flatten)]
    pub(crate) db_args: DbArgs,

    #[arg(long, help = "The duration in seconds to run the benchmark for.")]
    pub(crate) duration: Option<u32>,

    #[arg(
        long,
        help = "The key generator to use.",
        default_value_t = KeyGeneratorType::FixedSet
    )]
    pub(crate) key_generator: KeyGeneratorType,

    #[arg(
        long,
        help = "The number of keys to generate for FixedSet key generator.",
        default_value_t = 100_000
    )]
    pub(crate) key_count: u64,

    #[arg(
        long,
        help = "The length of the keys to generate.",
        default_value_t = 16
    )]
    pub(crate) key_len: usize,

    #[arg(
        long,
        help = "Whether to await durable writes.",
        default_value_t = false
    )]
    pub(crate) await_durable: bool,

    #[arg(long, help = "The number of read/write to spawn.", default_value_t = 4)]
    pub(crate) concurrency: u32,

    #[arg(long, help = "The number of rows to write.")]
    pub(crate) num_rows: Option<u64>,

    #[arg(
        long,
        help = "The length of the values to generate.",
        default_value_t = 1024
    )]
    pub(crate) val_len: usize,

    #[arg(
        long,
        help = "The percentage of writes to perform in each task.",
        default_value_t = 20
    )]
    pub(crate) put_percentage: u32,

    #[arg(
        long,
        help = "The percentage of gets that will return a value.",
        default_value_t = 95
    )]
    pub(crate) get_hit_percentage: u32,

    #[arg(
        long,
        help = "Disable the embedded compactor. Use when running a standalone coordinator and workers.",
        default_value_t = false
    )]
    pub(crate) no_compactor: bool,
}

/// Trait for types that can supply key generators
pub(crate) trait KeyGeneratorSupplier {
    fn key_generator(&self) -> KeyGeneratorType;
    fn key_len(&self) -> usize;
    fn key_count(&self) -> u64;

    fn key_gen_supplier(&self) -> Box<dyn Fn() -> Box<dyn KeyGenerator>> {
        let key_len = self.key_len();
        let key_count = self.key_count();
        let supplier: Box<dyn Fn() -> Box<dyn KeyGenerator>> = match self.key_generator() {
            KeyGeneratorType::Random => {
                info!(key_len, "using random key generator");
                Box::new(move || Box::new(RandomKeyGenerator::new(key_len)))
            }
            KeyGeneratorType::FixedSet => {
                info!(key_len, key_count, "using fixed set key generator");
                Box::new(move || Box::new(FixedSetKeyGenerator::new(key_len, key_count)))
            }
        };

        supplier
    }
}

impl KeyGeneratorSupplier for BenchmarkDbArgs {
    fn key_generator(&self) -> KeyGeneratorType {
        self.key_generator.clone()
    }

    fn key_len(&self) -> usize {
        self.key_len
    }

    fn key_count(&self) -> u64 {
        self.key_count
    }
}

#[derive(Clone)]
pub(crate) enum KeyGeneratorType {
    Random,
    FixedSet,
}

const KEY_GENERATOR_TYPE_RANDOM: &str = "Random";
const KEY_GENERATOR_TYPE_FIXEDSET: &str = "FixedSet";

impl ValueEnum for KeyGeneratorType {
    fn value_variants<'a>() -> &'a [Self] {
        &[KeyGeneratorType::Random, KeyGeneratorType::FixedSet]
    }

    fn to_possible_value(&self) -> Option<PossibleValue> {
        match self {
            KeyGeneratorType::Random => Some(PossibleValue::new(KEY_GENERATOR_TYPE_RANDOM)),
            KeyGeneratorType::FixedSet => Some(PossibleValue::new(KEY_GENERATOR_TYPE_FIXEDSET)),
        }
    }
}

impl Display for KeyGeneratorType {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                KeyGeneratorType::Random => KEY_GENERATOR_TYPE_RANDOM,
                KeyGeneratorType::FixedSet => KEY_GENERATOR_TYPE_FIXEDSET,
            }
        )
    }
}

fn parse_isolation_level(s: &str) -> Result<IsolationLevel, String> {
    match s.to_lowercase().as_str() {
        "snapshot" => Ok(IsolationLevel::Snapshot),
        "serializable" => Ok(IsolationLevel::SerializableSnapshot),
        _ => Err(format!(
            "invalid isolation level: '{}'. Valid options: 'snapshot', 'serializable'",
            s
        )),
    }
}

#[derive(Args, Clone)]
pub(crate) struct BenchmarkCompactionArgs {
    #[command(subcommand)]
    pub(crate) subcommand: CompactionSubcommands,
}

#[derive(Subcommand, Clone)]
#[command(about = "Benchmark SlateDB compaction.")]
pub(crate) enum CompactionSubcommands {
    Load(CompactionLoadArgs),
    Run(CompactionRunArgs),
    Clear(CompactionClearArgs),
}

#[derive(Args, Clone)]
#[command(about = "Load test data.")]
pub(crate) struct CompactionLoadArgs {
    #[arg(
        long,
        help = "Size of each SSTable in bytes.",
        default_value_t = 1_073_741_824
    )]
    pub(crate) sst_bytes: usize,

    #[arg(
        long,
        help = "Number of SSTables to use when loading data.",
        default_value_t = 4
    )]
    pub(crate) num_ssts: usize,

    #[arg(long, help = "Size of each key.", default_value_t = 32)]
    pub(crate) key_bytes: usize,

    #[arg(long, help = "Size of each value.", default_value_t = 224)]
    pub(crate) val_bytes: usize,

    #[arg(
        long,
        help = "Compression codec to use. If set, must `snappy`, `zlib`, `lz4`, or `zstd` (with the `--features` set)."
    )]
    pub(crate) compression_codec: Option<CompressionCodec>,
}

#[derive(Args, Clone)]
#[command(about = "Run a compaction.")]
pub(crate) struct CompactionRunArgs {
    #[arg(
        long,
        help = "Number of SSTables to use when running a compaction.",
        default_value_t = 4
    )]
    pub(crate) num_ssts: usize,

    #[arg(
        long,
        help = "A comma-separated list of sorted run IDs to compact from an existing database instead of the SSTs generated by the tool.",
        value_delimiter = ',',
        num_args = 0..
    )]
    pub(crate) compaction_sources: Option<Vec<u32>>,

    #[arg(long, help = "Destination sorted run ID.", default_value_t = 0)]
    pub(crate) compaction_destination: u32,

    #[arg(long, help = "Compression codec to use.")]
    pub(crate) compression_codec: Option<CompressionCodec>,
}

#[derive(Args, Clone)]
#[command(about = "Clear test data.")]
pub(crate) struct CompactionClearArgs {
    #[arg(
        long,
        help = "Number of SSTables to use when clearing data.",
        default_value_t = 4
    )]
    pub(crate) num_ssts: usize,
}

#[derive(Args, Clone)]
#[command(about = "Benchmark SlateDB transactions.")]
pub(crate) struct BenchmarkTransactionArgs {
    #[clap(flatten)]
    pub(crate) db_args: DbArgs,

    #[arg(long, help = "The duration in seconds to run the benchmark for.")]
    pub(crate) duration: Option<u32>,

    #[arg(
        long,
        help = "The key generator to use.",
        default_value_t = KeyGeneratorType::FixedSet
    )]
    pub(crate) key_generator: KeyGeneratorType,

    #[arg(
        long,
        help = "The number of keys to generate for FixedSet key generator.",
        default_value_t = 100_000
    )]
    pub(crate) key_count: u64,

    #[arg(
        long,
        help = "The length of the keys to generate.",
        default_value_t = 16
    )]
    pub(crate) key_len: usize,

    #[arg(long, help = "The number of concurrent workers.", default_value_t = 4)]
    pub(crate) concurrency: u32,

    #[arg(
        long,
        help = "The length of the values to generate.",
        default_value_t = 1024
    )]
    pub(crate) val_len: usize,

    #[arg(
        long,
        help = "Number of operations per transaction.",
        default_value_t = 10
    )]
    pub(crate) transaction_size: u32,

    #[arg(
        long,
        help = "Percentage of transactions that should abort/rollback.",
        default_value_t = 10
    )]
    pub(crate) abort_percentage: u32,

    #[arg(
        long,
        help = "Use WriteBatch instead of Transaction for comparison.",
        default_value_t = false
    )]
    pub(crate) use_write_batch: bool,

    #[arg(
        long,
        help = "Isolation level: 'snapshot' or 'serializable'.",
        value_parser = parse_isolation_level,
        default_value = "snapshot"
    )]
    pub(crate) isolation_level: IsolationLevel,

    #[arg(
        long,
        help = "Whether to await durable writes.",
        default_value_t = false
    )]
    pub(crate) await_durable: bool,
}

impl KeyGeneratorSupplier for BenchmarkTransactionArgs {
    fn key_generator(&self) -> KeyGeneratorType {
        self.key_generator.clone()
    }

    fn key_len(&self) -> usize {
        self.key_len
    }

    fn key_count(&self) -> u64 {
        self.key_count
    }
}
