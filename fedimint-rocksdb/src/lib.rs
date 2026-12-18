#![deny(clippy::pedantic)]
#![allow(clippy::missing_errors_doc)]
#![allow(clippy::must_use_candidate)]
#![allow(clippy::needless_lifetimes)]

pub mod envs;

use std::fmt;
use std::ops::Range;
use std::path::Path;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fedimint_core::db::{
    DatabaseError, DatabaseResult, IDatabaseTransactionOps, IDatabaseTransactionOpsCore,
    IRawDatabase, IRawDatabaseTransaction, PrefixStream,
};
use fedimint_core::task::block_in_place;
use fedimint_db_locked::{DbLockError, Locked, LockedBuilder};
use futures::stream;
pub use rocksdb;
use rocksdb::{
    DBRecoveryMode, OptimisticTransactionDB, OptimisticTransactionOptions, WriteOptions,
};
use tracing::{debug, warn};

use crate::envs::{
    FM_ROCKSDB_BLOCK_CACHE_SIZE_ENV, FM_ROCKSDB_WAL_SYNC_INTERVAL_MS_ENV,
    FM_ROCKSDB_WRITE_BUFFER_SIZE_ENV,
};

// turn an `iter` into a `Stream` where every `next` is ran inside
// `block_in_place` to offload the blocking calls
fn convert_to_async_stream<'i, I>(iter: I) -> impl futures::Stream<Item = I::Item> + use<I>
where
    I: Iterator + Send + 'i,
    I::Item: Send,
{
    stream::unfold(iter, |mut iter| async {
        fedimint_core::runtime::block_in_place(|| {
            let item = iter.next();
            item.map(|item| (item, iter))
        })
    })
}

/// Decides which commits get an `fsync`.
///
/// Upstream `fsync`s every commit. Because `AlephBFT` persists its backup
/// units to RocksDB on the consensus critical path (once per round after unit
/// batching, or a few dozen times per second without it, even while the
/// federation is idle), that turns into a constant stream of tiny synchronous
/// writes. On copy-on-write filesystems each one costs a full extent
/// allocation plus checksum updates, amplifying tiny records into megabytes
/// per second of physical writes.
///
/// When an interval is configured, commits are written without `fsync` and a
/// `flush_wal(true)` is issued at most once per interval instead. That call
/// syncs *every* live WAL file, so it also makes all preceding un-synced
/// commits durable — this is group commit, not "durability off".
///
/// Un-synced commits still reach the OS page cache, so they survive process
/// death, `SIGKILL`, OOM-kill and container restarts. A power loss or kernel
/// panic can discard them, back to the last synced commit. (That assumes the
/// host page cache is the last buffer in the stack; a hypervisor or network
/// block device caching underneath it can widen the window.)
///
/// The sync is claimed at *commit* time, not when a transaction is opened.
/// `begin_transaction` also serves read-only transactions, which are dropped
/// without committing — letting one claim the interval would mean the `fsync`
/// was accounted for but never performed, leaving the window unbounded.
#[derive(Debug)]
struct WalSyncPolicy {
    /// `None` means "`fsync` every commit" (the default).
    interval: Option<Duration>,
    epoch: Instant,
    /// Millis since `epoch` from which the next commit may claim the sync slot.
    /// Starts at 0 so the first commit after opening is always `fsync`-ed.
    next_sync_millis: AtomicU64,
}

impl WalSyncPolicy {
    fn from_env() -> Result<Self, RocksDbOpenError> {
        Ok(Self::new(parse_env_wal_sync_interval()?))
    }

    fn new(interval: Option<Duration>) -> Self {
        Self {
            interval,
            epoch: Instant::now(),
            next_sync_millis: AtomicU64::new(0),
        }
    }

    /// Claim this interval's explicit sync, if one is due.
    ///
    /// Returns `true` for exactly one caller per interval; that caller must then
    /// actually perform the sync. Call this only *after* a commit succeeds — a
    /// claim that does not result in an `fsync` silently widens the window.
    ///
    /// Always `false` when no interval is configured: those commits were already
    /// `fsync`-ed by `WriteOptions`, so an extra flush would be a second,
    /// redundant `fsync` on the default path.
    fn claim_sync(&self) -> bool {
        let Some(interval) = self.interval else {
            return false;
        };

        // Saturating conversions: a `u64` of milliseconds cannot realistically
        // overflow within a process lifetime (~584 million years).
        let now = u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
        let interval = u64::try_from(interval.as_millis()).unwrap_or(u64::MAX);
        let deadline = self.next_sync_millis.load(Ordering::Relaxed);

        if now < deadline {
            return false;
        }

        // Compare-and-swap so that exactly one of several concurrent
        // transactions claims the sync for this interval.
        self.next_sync_millis
            .compare_exchange(
                deadline,
                now.saturating_add(interval),
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok()
    }
}

#[derive(Debug)]
pub struct RocksDb {
    db: rocksdb::OptimisticTransactionDB,
    wal_sync: WalSyncPolicy,
}

pub struct RocksDbTransaction<'a>(
    rocksdb::Transaction<'a, rocksdb::OptimisticTransactionDB>,
    &'a RocksDb,
);

#[bon::bon]
impl RocksDb {
    /// Open the database using blocking IO
    #[builder(start_fn = build)]
    #[builder(finish_fn = open_blocking)]
    pub fn open_blocking(
        #[builder(start_fn)] db_path: impl AsRef<Path>,
    ) -> Result<Locked<RocksDb>, RocksDbOpenError> {
        let db_path = db_path.as_ref();

        block_in_place(|| {
            std::fs::create_dir_all(db_path.parent().ok_or(RocksDbOpenError::NoBaseDir)?)?;
            LockedBuilder::new(db_path)?.with_db(|| Self::open_blocking_unlocked(db_path))
        })
    }
}

impl<I1, S> RocksDbOpenBlockingBuilder<I1, S>
where
    S: rocks_db_open_blocking_builder::State,
    I1: std::convert::AsRef<std::path::Path>,
{
    /// Open the database
    #[allow(clippy::unused_async)]
    pub async fn open(self) -> Result<Locked<RocksDb>, RocksDbOpenError> {
        block_in_place(|| self.open_blocking())
    }
}

impl RocksDb {
    fn open_blocking_unlocked(db_path: &Path) -> Result<RocksDb, RocksDbOpenError> {
        let mut opts = get_default_options()?;
        let wal_sync = WalSyncPolicy::from_env()?;
        // WAL recovery mode is PointInTime unconditionally. Two independent
        // reasons:
        //
        // - WAL files are recycled rather than created anew at every memtable
        //   switch. Every commit syncs the WAL, and on ext4 a sync that grows a
        //   file also commits a journal transaction for its new size; a recycled
        //   file already has its full size, so a sync writes only the data.
        //   RocksDB disables recycling under TolerateCorruptedTailRecords: a
        //   recycled file's tail still holds records from its previous use,
        //   which PointInTime recognizes by their log number and treats as the
        //   end of the log.
        // - When `FM_ROCKSDB_WAL_SYNC_INTERVAL_MS` is set, several WAL files can
        //   hold un-synced commits at once and kernel writeback across separate
        //   files is unordered. A retired WAL can lose its tail while a newer one
        //   persists fully; TolerateCorruptedTailRecords would silently stop
        //   reading the torn file and then replay the newer one in full, leaving
        //   a hole in the middle. PointInTime stops at the first gap, yielding a
        //   consistent prefix of committed transactions.
        //
        // After an unclean shutdown PointInTime recovers the same synced (or
        // committed, with an interval) prefix. It differs on corruption in the
        // middle of a WAL (a failing disk rather than a crash): PointInTime
        // opens the database with the writes before the corruption, where
        // TolerateCorruptedTailRecords refuses to open it.
        opts.set_wal_recovery_mode(DBRecoveryMode::PointInTime);
        opts.set_recycle_log_file_num(WAL_RECYCLE_FILES);

        if let Some(interval) = wal_sync.interval {
            // Warn, not debug: this is a durability relaxation that applies to
            // every process reading the env var, and it must be visible at
            // default log levels.
            warn!(
                target: "fedimint-rocksdb",
                interval_ms = interval.as_millis(),
                path = %db_path.display(),
                "Durability relaxed: commits are not individually fsynced"
            );
        }

        let db: rocksdb::OptimisticTransactionDB =
            rocksdb::OptimisticTransactionDB::<rocksdb::SingleThreaded>::open(&opts, db_path)?;
        Ok(RocksDb { db, wal_sync })
    }

    pub fn inner(&self) -> &rocksdb::OptimisticTransactionDB {
        &self.db
    }
}

// TODO: Remove this and inline it in the places where it's used.
fn is_power_of_two(num: usize) -> bool {
    num.is_power_of_two()
}

impl fmt::Debug for RocksDbReadOnlyTransaction<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RocksDbTransaction")
    }
}

impl fmt::Debug for RocksDbTransaction<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RocksDbTransaction")
    }
}

#[test]
fn is_power_of_two_sanity() {
    assert!(!is_power_of_two(0));
    assert!(is_power_of_two(1));
    assert!(is_power_of_two(2));
    assert!(!is_power_of_two(3));
    assert!(is_power_of_two(4));
    assert!(!is_power_of_two(5));
    assert!(is_power_of_two(2 << 10));
    assert!(!is_power_of_two((2 << 10) + 1));
}

/// Default write buffer size: 16 MiB (`RocksDB` default is 64 MiB).
///
/// Every flush writes a level-0 table, and while the database is small
/// compaction rewrites it together with the whole database, so the number of
/// flushes drives compaction writes. Under load a 2 MiB buffer flushed several
/// times per session; 16 MiB halves compaction writes. With at most two write
/// buffers, memtables use at most 32 MiB.
const DEFAULT_WRITE_BUFFER_SIZE: usize = 16 * 1024 * 1024;

/// WAL files kept for reuse; see `open_blocking_unlocked`.
const WAL_RECYCLE_FILES: usize = 4;

/// Default block cache size: 2 MiB (`RocksDB` default is 8 MiB).
/// Index/filter blocks are placed in this cache too
/// (`set_cache_index_and_filter_blocks`), so everything is bounded.
/// We only need correctness, not throughput, so we keep this minimal.
const DEFAULT_BLOCK_CACHE_SIZE: usize = 2 * 1024 * 1024;

/// Default max open files: 256 (`RocksDB` default is unlimited which
/// consumes memory for each open file handle and associated metadata)
const DEFAULT_MAX_OPEN_FILES: i32 = 256;

fn parse_env_size(env_name: &'static str) -> Result<Option<usize>, RocksDbOpenError> {
    let Ok(var) = std::env::var(env_name) else {
        return Ok(None);
    };
    let size: usize = FromStr::from_str(&var).map_err(|source| RocksDbOpenError::EnvParse {
        var: env_name,
        source,
    })?;
    if !is_power_of_two(size) {
        return Err(RocksDbOpenError::EnvNotPowerOfTwo { var: env_name });
    }
    Ok(Some(size))
}

/// Upper bound on the configurable sync interval. Beyond this the setting
/// stops being "bounded durability" and becomes "effectively never sync", which
/// is much more likely to be a typo or a seconds/milliseconds mix-up than an
/// intent.
const MAX_WAL_SYNC_INTERVAL_MS: u64 = 60_000;

/// Parse [`FM_ROCKSDB_WAL_SYNC_INTERVAL_MS_ENV`].
///
/// Unset or `0` yields `None`, meaning every commit is `fsync`-ed.
fn parse_env_wal_sync_interval() -> Result<Option<Duration>, RocksDbOpenError> {
    let Ok(var) = std::env::var(FM_ROCKSDB_WAL_SYNC_INTERVAL_MS_ENV) else {
        return Ok(None);
    };
    parse_env_wal_sync_interval_from(Some(&var))
}

/// Env-independent core of [`parse_env_wal_sync_interval`], so it is testable
/// without mutating process-global state.
fn parse_env_wal_sync_interval_from(
    var: Option<&str>,
) -> Result<Option<Duration>, RocksDbOpenError> {
    let Some(var) = var else {
        return Ok(None);
    };
    let millis: u64 =
        FromStr::from_str(var.trim()).map_err(|source| RocksDbOpenError::EnvParse {
            var: FM_ROCKSDB_WAL_SYNC_INTERVAL_MS_ENV,
            source,
        })?;
    if millis > MAX_WAL_SYNC_INTERVAL_MS {
        return Err(RocksDbOpenError::EnvOutOfRange {
            var: FM_ROCKSDB_WAL_SYNC_INTERVAL_MS_ENV,
            value: millis,
            max: MAX_WAL_SYNC_INTERVAL_MS,
        });
    }
    Ok((millis != 0).then(|| Duration::from_millis(millis)))
}

fn get_default_options() -> Result<rocksdb::Options, RocksDbOpenError> {
    let mut opts = rocksdb::Options::default();

    let write_buffer_size =
        parse_env_size(FM_ROCKSDB_WRITE_BUFFER_SIZE_ENV)?.unwrap_or(DEFAULT_WRITE_BUFFER_SIZE);
    opts.set_write_buffer_size(write_buffer_size);

    // Keep at most 2 write buffers (1 active + 1 flushing)
    opts.set_max_write_buffer_number(2);

    let block_cache_size =
        parse_env_size(FM_ROCKSDB_BLOCK_CACHE_SIZE_ENV)?.unwrap_or(DEFAULT_BLOCK_CACHE_SIZE);
    let cache = rocksdb::Cache::new_lru_cache(block_cache_size);
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_block_cache(&cache);
    // Put index and filter blocks into the block cache so they are
    // bounded by the same memory budget instead of growing unbounded.
    block_opts.set_cache_index_and_filter_blocks(true);
    opts.set_block_based_table_factory(&block_opts);

    opts.set_max_open_files(DEFAULT_MAX_OPEN_FILES);

    debug!(
        write_buffer_size,
        block_cache_size,
        max_open_files = DEFAULT_MAX_OPEN_FILES,
        "RocksDB memory options"
    );

    opts.create_if_missing(true);
    Ok(opts)
}

#[derive(Debug)]
pub struct RocksDbReadOnly(rocksdb::DB);

pub struct RocksDbReadOnlyTransaction<'a>(&'a rocksdb::DB);

impl RocksDbReadOnly {
    #[allow(clippy::unused_async)]
    pub async fn open_read_only(
        db_path: impl AsRef<Path>,
    ) -> Result<RocksDbReadOnly, RocksDbOpenError> {
        let db_path = db_path.as_ref();
        block_in_place(|| Self::open_read_only_blocking(db_path))
    }

    pub fn open_read_only_blocking(db_path: &Path) -> Result<RocksDbReadOnly, RocksDbOpenError> {
        let opts = get_default_options()?;
        // Note: rocksdb is OK if one process has write access, and other read-access
        let db = rocksdb::DB::open_for_read_only(&opts, db_path, false)?;
        Ok(RocksDbReadOnly(db))
    }
}

/// Why a [`RocksDb`] or [`RocksDbReadOnly`] could not be opened.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RocksDbOpenError {
    /// The database path has no parent directory to create; only when
    /// opening for writing.
    #[error("db path must have a base dir")]
    NoBaseDir,

    /// The parent directory of the database could not be created; only when
    /// opening for writing.
    #[error(transparent)]
    CreateDir(#[from] std::io::Error),

    /// The lock file next to the database could not be opened or locked;
    /// only when opening for writing.
    #[error(transparent)]
    Lock(#[from] DbLockError),

    /// An environment override is not a valid number for its type.
    #[error("Could not parse {var}")]
    EnvParse {
        /// The environment variable.
        var: &'static str,
        /// Why its value could not be parsed.
        #[source]
        source: std::num::ParseIntError,
    },

    /// An environment override exceeds its accepted range.
    #[error("{var} is {value}, which exceeds the maximum of {max}")]
    EnvOutOfRange {
        /// The environment variable.
        var: &'static str,
        /// The configured value.
        value: u64,
        /// The largest accepted value.
        max: u64,
    },

    /// A size override in the environment is not a power of two.
    #[error("{var} is not a power of 2")]
    EnvNotPowerOfTwo {
        /// The environment variable.
        var: &'static str,
    },

    /// `RocksDB` could not open the database.
    #[error(transparent)]
    RocksDb(#[from] rocksdb::Error),
}

impl From<rocksdb::OptimisticTransactionDB> for RocksDb {
    fn from(db: OptimisticTransactionDB) -> Self {
        // This conversion cannot report errors, so a malformed interval falls
        // back to the conservative "fsync every commit" behaviour. The path
        // fedimintd actually uses (`open_blocking_unlocked`) surfaces the error
        // at startup instead.
        let wal_sync = WalSyncPolicy::from_env().unwrap_or_else(|err| {
            warn!(
                target: "fedimint-rocksdb",
                err = %err,
                "Ignoring invalid WAL sync interval, syncing every commit"
            );
            WalSyncPolicy::new(None)
        });
        RocksDb { db, wal_sync }
    }
}

impl From<RocksDb> for rocksdb::OptimisticTransactionDB {
    fn from(db: RocksDb) -> Self {
        db.db
    }
}

// When finding by prefix iterating in Reverse order, we need to start from
// "prefix+1" instead of "prefix", using lexicographic ordering. See the tests
// below.
// Will return None if there is no next prefix (i.e prefix is already the last
// possible/max one)
fn next_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut next_prefix = prefix.to_vec();
    let mut is_last_prefix = true;
    for i in (0..next_prefix.len()).rev() {
        next_prefix[i] = next_prefix[i].wrapping_add(1);
        if next_prefix[i] > 0 {
            is_last_prefix = false;
            break;
        }
    }
    if is_last_prefix {
        // The given prefix is already the last/max prefix, so there is no next prefix,
        // return None to represent that
        None
    } else {
        Some(next_prefix)
    }
}

#[async_trait]
impl IRawDatabase for RocksDb {
    type Transaction<'a> = RocksDbTransaction<'a>;
    async fn begin_transaction<'a>(&'a self) -> RocksDbTransaction {
        let mut optimistic_options = OptimisticTransactionOptions::default();
        optimistic_options.set_snapshot(true);

        let mut write_options = WriteOptions::default();
        // Make sure we never lose data on unclean shutdown, unless the operator
        // explicitly opted into a bounded window via
        // `FM_ROCKSDB_WAL_SYNC_INTERVAL_MS`. See `WalSyncPolicy`.
        //
        // Deliberately NOT decided here: this is also the entry point for
        // read-only transactions (`begin_transaction_nc`), which are dropped
        // without ever committing. Deciding here would let a reader consume the
        // interval's sync and never perform it. The sync is issued explicitly
        // after a successful commit instead.
        write_options.set_sync(self.wal_sync.interval.is_none());

        RocksDbTransaction(
            self.db.transaction_opt(&write_options, &optimistic_options),
            self,
        )
    }

    fn checkpoint(&self, backup_path: &Path) -> DatabaseResult<()> {
        // Flush before the checkpoint does. The checkpoint disables file
        // deletions and then flushes, and RocksDB does not reuse a recycled
        // WAL file while file deletions are disabled. When the memtable does
        // not fill up between checkpoints (an idle federation checkpoints
        // every session), that flush would be the only WAL switch, so no WAL
        // file would ever be reused. Flushing here switches the WAL with
        // deletions enabled; the checkpoint's own flush then finds an empty
        // memtable and creates no WAL.
        self.db.flush().map_err(DatabaseError::backend)?;
        let checkpoint =
            rocksdb::checkpoint::Checkpoint::new(&self.db).map_err(DatabaseError::backend)?;
        checkpoint
            .create_checkpoint(backup_path)
            .map_err(DatabaseError::backend)?;
        Ok(())
    }
}

#[async_trait]
impl IRawDatabase for RocksDbReadOnly {
    type Transaction<'a> = RocksDbReadOnlyTransaction<'a>;
    async fn begin_transaction<'a>(&'a self) -> RocksDbReadOnlyTransaction<'a> {
        RocksDbReadOnlyTransaction(&self.0)
    }

    fn checkpoint(&self, backup_path: &Path) -> DatabaseResult<()> {
        let checkpoint =
            rocksdb::checkpoint::Checkpoint::new(&self.0).map_err(DatabaseError::backend)?;
        checkpoint
            .create_checkpoint(backup_path)
            .map_err(DatabaseError::backend)?;
        Ok(())
    }
}

#[async_trait]
impl IDatabaseTransactionOpsCore for RocksDbTransaction<'_> {
    async fn raw_insert_bytes(
        &mut self,
        key: &[u8],
        value: &[u8],
    ) -> DatabaseResult<Option<Vec<u8>>> {
        fedimint_core::runtime::block_in_place(|| {
            let val = self.0.snapshot().get(key).unwrap();
            self.0.put(key, value).map_err(DatabaseError::backend)?;
            Ok(val)
        })
    }

    async fn raw_get_bytes(&mut self, key: &[u8]) -> DatabaseResult<Option<Vec<u8>>> {
        fedimint_core::runtime::block_in_place(|| {
            self.0.snapshot().get(key).map_err(DatabaseError::backend)
        })
    }

    async fn raw_remove_entry(&mut self, key: &[u8]) -> DatabaseResult<Option<Vec<u8>>> {
        fedimint_core::runtime::block_in_place(|| {
            let val = self.0.snapshot().get(key).unwrap();
            self.0.delete(key).map_err(DatabaseError::backend)?;
            Ok(val)
        })
    }

    async fn raw_find_by_prefix(&mut self, key_prefix: &[u8]) -> DatabaseResult<PrefixStream<'_>> {
        Ok(fedimint_core::runtime::block_in_place(|| {
            let prefix = key_prefix.to_vec();
            let mut options = rocksdb::ReadOptions::default();
            options.set_iterate_range(rocksdb::PrefixRange(prefix.clone()));
            let iter = self.0.snapshot().iterator_opt(
                rocksdb::IteratorMode::From(&prefix, rocksdb::Direction::Forward),
                options,
            );
            let rocksdb_iter = iter.map_while(move |res| {
                let (key_bytes, value_bytes) = res.expect("Error reading from RocksDb");
                key_bytes
                    .starts_with(&prefix)
                    .then_some((key_bytes.to_vec(), value_bytes.to_vec()))
            });
            Box::pin(convert_to_async_stream(rocksdb_iter))
        }))
    }

    async fn raw_find_by_range(&mut self, range: Range<&[u8]>) -> DatabaseResult<PrefixStream<'_>> {
        Ok(fedimint_core::runtime::block_in_place(|| {
            let range = Range {
                start: range.start.to_vec(),
                end: range.end.to_vec(),
            };
            let mut options = rocksdb::ReadOptions::default();
            options.set_iterate_range(range.clone());
            let iter = self.0.snapshot().iterator_opt(
                rocksdb::IteratorMode::From(&range.start, rocksdb::Direction::Forward),
                options,
            );
            let rocksdb_iter = iter.map_while(move |res| {
                let (key_bytes, value_bytes) = res.expect("Error reading from RocksDb");
                (key_bytes.as_ref() < range.end.as_slice())
                    .then_some((key_bytes.to_vec(), value_bytes.to_vec()))
            });
            Box::pin(convert_to_async_stream(rocksdb_iter))
        }))
    }

    async fn raw_remove_by_prefix(&mut self, key_prefix: &[u8]) -> DatabaseResult<()> {
        fedimint_core::runtime::block_in_place(|| {
            // Note: delete_range is not supported in Transactions :/
            let mut options = rocksdb::ReadOptions::default();
            options.set_iterate_range(rocksdb::PrefixRange(key_prefix.to_owned()));
            let iter = self
                .0
                .snapshot()
                .iterator_opt(
                    rocksdb::IteratorMode::From(key_prefix, rocksdb::Direction::Forward),
                    options,
                )
                .map_while(|res| {
                    res.map(|(key_bytes, _)| {
                        key_bytes
                            .starts_with(key_prefix)
                            .then_some(key_bytes.to_vec())
                    })
                    .transpose()
                });

            for item in iter {
                let key = item.map_err(DatabaseError::backend)?;
                self.0.delete(key).map_err(DatabaseError::backend)?;
            }

            Ok(())
        })
    }

    async fn raw_find_by_prefix_sorted_descending(
        &mut self,
        key_prefix: &[u8],
    ) -> DatabaseResult<PrefixStream<'_>> {
        let prefix = key_prefix.to_vec();
        let next_prefix = next_prefix(&prefix);
        let iterator_mode = if let Some(next_prefix) = &next_prefix {
            rocksdb::IteratorMode::From(next_prefix, rocksdb::Direction::Reverse)
        } else {
            rocksdb::IteratorMode::End
        };
        Ok(fedimint_core::runtime::block_in_place(|| {
            let mut options = rocksdb::ReadOptions::default();
            options.set_iterate_range(rocksdb::PrefixRange(prefix.clone()));
            let iter = self.0.snapshot().iterator_opt(iterator_mode, options);
            let rocksdb_iter = iter.map_while(move |res| {
                let (key_bytes, value_bytes) = res.expect("Error reading from RocksDb");
                key_bytes
                    .starts_with(&prefix)
                    .then_some((key_bytes.to_vec(), value_bytes.to_vec()))
            });
            Box::pin(convert_to_async_stream(rocksdb_iter))
        }))
    }
}

impl IDatabaseTransactionOps for RocksDbTransaction<'_> {}

#[async_trait]
impl IRawDatabaseTransaction for RocksDbTransaction<'_> {
    async fn commit_tx(self) -> DatabaseResult<()> {
        let db = self.1;
        fedimint_core::runtime::block_in_place(|| {
            match self.0.commit() {
                Ok(()) => {
                    // Only a commit that actually succeeded may claim the
                    // interval's sync, so read-only and rolled-back
                    // transactions cannot consume it without performing it.
                    if db.wal_sync.claim_sync() {
                        // Syncs every live WAL, so this also makes all
                        // preceding un-synced commits durable.
                        if let Err(err) = db.db.flush_wal(true) {
                            return Err(DatabaseError::backend(err));
                        }
                    }
                    Ok(())
                }
                Err(err) => {
                    // `Busy` means another transaction wrote a key this one also wrote,
                    // after our snapshot was taken. `TryAgain` means RocksDB could not
                    // check for conflicts at all, because our snapshot is older than the
                    // write history it retains — a different failure with a different
                    // fix, so it gets its own variant.
                    //
                    // Anything else keeps its original kind and message: collapsing
                    // unrelated failures into a conflict hides what actually went wrong.
                    // Note that `Database::autocommit` retries on any commit error, so
                    // nothing here changes which errors it recovers from.
                    //
                    // See: https://github.com/fedimint/fedimint/issues/8077
                    // See: https://github.com/fedimint/fedimint/issues/8872
                    match err.kind() {
                        rocksdb::ErrorKind::Busy => Err(DatabaseError::WriteConflict),
                        rocksdb::ErrorKind::TryAgain => Err(DatabaseError::snapshot_too_old(err)),
                        _ => Err(DatabaseError::backend(err)),
                    }
                }
            }
        })
    }
}

#[async_trait]
impl IDatabaseTransactionOpsCore for RocksDbReadOnlyTransaction<'_> {
    async fn raw_insert_bytes(
        &mut self,
        _key: &[u8],
        _value: &[u8],
    ) -> DatabaseResult<Option<Vec<u8>>> {
        panic!("Cannot insert into a read only transaction");
    }

    async fn raw_get_bytes(&mut self, key: &[u8]) -> DatabaseResult<Option<Vec<u8>>> {
        fedimint_core::runtime::block_in_place(|| {
            self.0.snapshot().get(key).map_err(DatabaseError::backend)
        })
    }

    async fn raw_remove_entry(&mut self, _key: &[u8]) -> DatabaseResult<Option<Vec<u8>>> {
        panic!("Cannot remove from a read only transaction");
    }

    async fn raw_find_by_range(&mut self, range: Range<&[u8]>) -> DatabaseResult<PrefixStream<'_>> {
        Ok(fedimint_core::runtime::block_in_place(|| {
            let range = Range {
                start: range.start.to_vec(),
                end: range.end.to_vec(),
            };
            let mut options = rocksdb::ReadOptions::default();
            options.set_iterate_range(range.clone());
            let iter = self.0.snapshot().iterator_opt(
                rocksdb::IteratorMode::From(&range.start, rocksdb::Direction::Forward),
                options,
            );
            let rocksdb_iter = iter.map_while(move |res| {
                let (key_bytes, value_bytes) = res.expect("Error reading from RocksDb");
                (key_bytes.as_ref() < range.end.as_slice())
                    .then_some((key_bytes.to_vec(), value_bytes.to_vec()))
            });
            Box::pin(convert_to_async_stream(rocksdb_iter))
        }))
    }

    async fn raw_find_by_prefix(&mut self, key_prefix: &[u8]) -> DatabaseResult<PrefixStream<'_>> {
        Ok(fedimint_core::runtime::block_in_place(|| {
            let prefix = key_prefix.to_vec();
            let mut options = rocksdb::ReadOptions::default();
            options.set_iterate_range(rocksdb::PrefixRange(prefix.clone()));
            let iter = self.0.snapshot().iterator_opt(
                rocksdb::IteratorMode::From(&prefix, rocksdb::Direction::Forward),
                options,
            );
            let rocksdb_iter = iter.map_while(move |res| {
                let (key_bytes, value_bytes) = res.expect("Error reading from RocksDb");
                key_bytes
                    .starts_with(&prefix)
                    .then_some((key_bytes.to_vec(), value_bytes.to_vec()))
            });
            Box::pin(convert_to_async_stream(rocksdb_iter))
        }))
    }

    async fn raw_remove_by_prefix(&mut self, _key_prefix: &[u8]) -> DatabaseResult<()> {
        panic!("Cannot remove from a read only transaction");
    }

    async fn raw_find_by_prefix_sorted_descending(
        &mut self,
        key_prefix: &[u8],
    ) -> DatabaseResult<PrefixStream<'_>> {
        let prefix = key_prefix.to_vec();
        let next_prefix = next_prefix(&prefix);
        let iterator_mode = if let Some(next_prefix) = &next_prefix {
            rocksdb::IteratorMode::From(next_prefix, rocksdb::Direction::Reverse)
        } else {
            rocksdb::IteratorMode::End
        };
        Ok(fedimint_core::runtime::block_in_place(|| {
            let mut options = rocksdb::ReadOptions::default();
            options.set_iterate_range(rocksdb::PrefixRange(prefix.clone()));
            let iter = self.0.snapshot().iterator_opt(iterator_mode, options);
            let rocksdb_iter = iter.map_while(move |res| {
                let (key_bytes, value_bytes) = res.expect("Error reading from RocksDb");
                key_bytes
                    .starts_with(&prefix)
                    .then_some((key_bytes.to_vec(), value_bytes.to_vec()))
            });
            Box::pin(stream::iter(rocksdb_iter))
        }))
    }
}

impl IDatabaseTransactionOps for RocksDbReadOnlyTransaction<'_> {}

#[async_trait]
impl IRawDatabaseTransaction for RocksDbReadOnlyTransaction<'_> {
    async fn commit_tx(self) -> DatabaseResult<()> {
        panic!("Cannot commit a read only transaction");
    }
}

#[cfg(test)]
mod wal_sync_policy_tests {
    use super::*;

    /// With no interval configured, `WriteOptions` already `fsync`s every
    /// commit, so the commit path must not issue a second, redundant flush.
    #[test]
    fn no_explicit_sync_when_disabled() {
        let policy = WalSyncPolicy::new(None);
        for _ in 0..100 {
            assert!(
                !policy.claim_sync(),
                "default path must not add an extra fsync on top of set_sync(true)"
            );
        }
    }

    #[test]
    fn syncs_first_commit_then_rate_limits() {
        let policy = WalSyncPolicy::new(Some(Duration::from_secs(30)));

        // The commit right after opening must be durable.
        assert!(policy.claim_sync());

        // Everything within the interval rides on that fsync.
        for _ in 0..100 {
            assert!(!policy.claim_sync());
        }
    }

    #[test]
    fn syncs_again_once_interval_elapses() {
        let policy = WalSyncPolicy::new(Some(Duration::from_millis(50)));

        assert!(policy.claim_sync());
        assert!(!policy.claim_sync());

        std::thread::sleep(Duration::from_millis(75));

        // A new interval means a new fsync, which also makes every commit
        // skipped above durable.
        assert!(policy.claim_sync());
        assert!(!policy.claim_sync());
    }

    #[test]
    fn only_one_concurrent_commit_claims_the_sync() {
        let policy = std::sync::Arc::new(WalSyncPolicy::new(Some(Duration::from_secs(30))));
        let claims = std::sync::Arc::new(AtomicU64::new(0));

        let threads: Vec<_> = (0..16)
            .map(|_| {
                let policy = policy.clone();
                let claims = claims.clone();
                std::thread::spawn(move || {
                    for _ in 0..1000 {
                        if policy.claim_sync() {
                            claims.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                })
            })
            .collect();

        for thread in threads {
            thread.join().expect("thread panicked");
        }

        // Racing transactions must not each take the slot for one interval.
        assert_eq!(claims.load(Ordering::Relaxed), 1);
    }

    /// Regression test: opening transactions must not consume the interval's
    /// sync. `begin_transaction` also serves read-only transactions, which are
    /// dropped without committing, so claiming there would account for an
    /// `fsync` that never happens and leave the un-synced window unbounded.
    #[tokio::test(flavor = "multi_thread")]
    async fn read_only_transactions_do_not_consume_the_sync() {
        let dir = tempfile::Builder::new()
            .prefix("fm-walsync")
            .tempdir()
            .expect("tempdir");

        let db = RocksDb::open_blocking_unlocked(&dir.path().join("db")).expect("open");
        // Simulate a configured interval without touching process-global env.
        let db = RocksDb {
            wal_sync: WalSyncPolicy::new(Some(Duration::from_millis(1))),
            ..db
        };

        // Well past the interval, so any claim would be granted.
        std::thread::sleep(Duration::from_millis(5));

        for _ in 0..50 {
            let tx = db.begin_transaction().await;
            drop(tx);
        }

        assert_eq!(
            db.wal_sync.next_sync_millis.load(Ordering::Relaxed),
            0,
            "opening (and dropping) transactions must leave the sync unclaimed"
        );

        // A real commit does claim it.
        let mut tx = db.begin_transaction().await;
        tx.raw_insert_bytes(b"k", b"v").await.expect("insert");
        tx.commit_tx().await.expect("commit");

        assert_ne!(
            db.wal_sync.next_sync_millis.load(Ordering::Relaxed),
            0,
            "a committed transaction must claim the sync"
        );
    }

    #[test]
    fn rejects_absurd_intervals() {
        assert!(
            parse_env_wal_sync_interval_from(Some(&MAX_WAL_SYNC_INTERVAL_MS.to_string())).is_ok()
        );
        assert!(
            parse_env_wal_sync_interval_from(Some(&(MAX_WAL_SYNC_INTERVAL_MS + 1).to_string()))
                .is_err(),
            "an interval past the cap must be rejected, not silently disable syncing"
        );
        assert!(parse_env_wal_sync_interval_from(Some(&u64::MAX.to_string())).is_err());
    }

    #[test]
    fn zero_and_unset_mean_sync_every_commit() {
        // Guards the default: the patch must be inert unless opted into.
        assert_eq!(parse_env_wal_sync_interval_from(None).expect("valid"), None);
        assert_eq!(
            parse_env_wal_sync_interval_from(Some("0")).expect("valid"),
            None
        );
        assert_eq!(
            parse_env_wal_sync_interval_from(Some(" 5000 ")).expect("valid"),
            Some(Duration::from_secs(5))
        );
        assert!(parse_env_wal_sync_interval_from(Some("nonsense")).is_err());
    }
}

#[cfg(test)]
mod fedimint_rocksdb_tests;
