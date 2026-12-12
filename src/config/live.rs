//! The settings `CONFIG SET` changes while the server runs, which every
//! clone of the [`Config`](super::Config) shares, and the I/O threads
//! read too.

use std::sync::atomic::{AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};

use crate::network::{AppendFsync, InputLimits};

/// Settings that change at runtime, held where each connection, the cron
/// and the I/O threads read their value of now. `CONFIG GET` shows the
/// value here, which is the one in effect: a connection takes a new
/// `proto-max-bulk-len` before it next parses. `client-query-buffer-limit`
/// is read as each connection opens, as `CONFIG SET` cannot change it yet.
pub struct Live {
    /// `proto-max-bulk-len`: see [`InputLimits::max_bulk_len`].
    max_bulk_len: AtomicUsize,
    /// `client-query-buffer-limit`: see [`InputLimits::query_buffer`].
    query_buffer: AtomicUsize,
    /// `appendfsync`, as [`AppendFsync::code`] gives it.
    appendfsync: AtomicU8,
    /// `auto-aof-rewrite-percentage`: how much the AOF must grow since the
    /// last rewrite, in percent, for another to start, or 0 never to.
    auto_aof_rewrite_percentage: AtomicU32,
    /// `auto-aof-rewrite-min-size`: the size the AOF must pass for that.
    auto_aof_rewrite_min_size: AtomicU64,
}

/// Redis' default `auto-aof-rewrite-percentage`.
const DEFAULT_AUTO_AOF_REWRITE_PERCENTAGE: u32 = 100;
/// Redis' default `auto-aof-rewrite-min-size`: 64 MiB.
const DEFAULT_AUTO_AOF_REWRITE_MIN_SIZE: u64 = 64 * 1024 * 1024;

impl Default for Live {
    /// Redis' defaults.
    fn default() -> Self {
        let limits = InputLimits::default();
        Live {
            max_bulk_len: AtomicUsize::new(limits.max_bulk_len),
            query_buffer: AtomicUsize::new(limits.query_buffer),
            appendfsync: AtomicU8::new(AppendFsync::EverySec.code()),
            auto_aof_rewrite_percentage: AtomicU32::new(DEFAULT_AUTO_AOF_REWRITE_PERCENTAGE),
            auto_aof_rewrite_min_size: AtomicU64::new(DEFAULT_AUTO_AOF_REWRITE_MIN_SIZE),
        }
    }
}

impl Live {
    /// The limits on client input of now.
    #[must_use]
    pub fn input_limits(&self) -> InputLimits {
        InputLimits {
            max_bulk_len: self.max_bulk_len(),
            query_buffer: self.query_buffer.load(Ordering::Relaxed),
        }
    }

    /// Limit client input to `limits`.
    pub fn set_input_limits(&self, limits: InputLimits) {
        self.set_max_bulk_len(limits.max_bulk_len);
        self.query_buffer
            .store(limits.query_buffer, Ordering::Relaxed);
    }

    /// `proto-max-bulk-len`.
    #[must_use]
    pub fn max_bulk_len(&self) -> usize {
        self.max_bulk_len.load(Ordering::Relaxed)
    }

    /// Set `proto-max-bulk-len`, which each connection takes before it
    /// next parses.
    pub fn set_max_bulk_len(&self, len: usize) {
        self.max_bulk_len.store(len, Ordering::Relaxed);
    }

    /// `appendfsync`.
    #[must_use]
    pub fn appendfsync(&self) -> AppendFsync {
        AppendFsync::from_code(self.appendfsync.load(Ordering::Relaxed))
    }

    /// Set `appendfsync`. The caller tells the open AOF, if any, too:
    /// see [`AofWriter::set_fsync`](crate::network::AofWriter::set_fsync).
    pub fn set_appendfsync(&self, policy: AppendFsync) {
        self.appendfsync.store(policy.code(), Ordering::Relaxed);
    }

    /// `auto-aof-rewrite-percentage`.
    #[must_use]
    pub fn auto_aof_rewrite_percentage(&self) -> u32 {
        self.auto_aof_rewrite_percentage.load(Ordering::Relaxed)
    }

    /// Set `auto-aof-rewrite-percentage`, which the cron's next check reads.
    pub fn set_auto_aof_rewrite_percentage(&self, percentage: u32) {
        self.auto_aof_rewrite_percentage
            .store(percentage, Ordering::Relaxed);
    }

    /// `auto-aof-rewrite-min-size`.
    #[must_use]
    pub fn auto_aof_rewrite_min_size(&self) -> u64 {
        self.auto_aof_rewrite_min_size.load(Ordering::Relaxed)
    }

    /// Set `auto-aof-rewrite-min-size`, which the cron's next check reads.
    pub fn set_auto_aof_rewrite_min_size(&self, size: u64) {
        self.auto_aof_rewrite_min_size
            .store(size, Ordering::Relaxed);
    }
}
