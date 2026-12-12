//! The settings `CONFIG SET` changes while the server runs, which every
//! clone of the [`Config`](super::Config) shares, and the I/O threads
//! read too.

use std::sync::atomic::{
    AtomicBool, AtomicI32, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering,
};
use std::sync::Mutex;
use std::time::Duration;

use crate::data::Classes;
use crate::network::{AppendFsync, ClientClass, InputLimits, OutputLimit, ShutdownFlags};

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
    /// `client-output-buffer-limit`, for each class in
    /// [`ClientClass::ALL`]'s order.
    output_limits: [OutputLimitCell; 3],
    /// `save`: when the cron starts a `BGSAVE`, and whether `SHUTDOWN` and
    /// `FLUSHALL` save. With no rules, the cron never saves, and neither
    /// `SHUTDOWN` nor `FLUSHALL` saves unless told to.
    save_rules: Mutex<Vec<SaveRule>>,
    /// `notify-keyspace-events`, as [`Classes::bits`] gives it.
    notify_keyspace_events: AtomicU32,
    /// `replica-ignore-disk-write-errors`: whether a replica applies its
    /// leader's writes while it cannot write them to disk, rather than
    /// exit, as Redis' `serverPanic`.
    replica_ignore_disk_write_errors: AtomicBool,
    /// `replica-priority`, which a replica reports to Sentinel in `INFO`.
    replica_priority: AtomicU32,
    /// `replica-read-only`: whether a replica refuses its clients' writes.
    replica_read_only: AtomicBool,
    /// `replica-announced`, which a replica reports to Sentinel in `INFO`.
    replica_announced: AtomicBool,
    /// `stop-writes-on-bgsave-error`: whether writes are refused while the
    /// last `BGSAVE` failed and a `save` rule is set.
    stop_writes_on_bgsave_error: AtomicBool,
    /// `rdb-del-sync-files`: whether a replica without `save` rules
    /// removes the RDB file a full sync wrote once it has loaded it.
    rdb_del_sync_files: AtomicBool,
    /// `shutdown-on-sigint`: the flags a SIGINT shuts down with, as
    /// [`ShutdownFlags::bits`] gives them.
    shutdown_on_sigint: AtomicU8,
    /// `shutdown-on-sigterm`: the flags a SIGTERM shuts down with, as
    /// [`ShutdownFlags::bits`] gives them.
    shutdown_on_sigterm: AtomicU8,
    /// `repl-diskless-load`, as [`DisklessLoad::ALL`] numbers it.
    repl_diskless_load: AtomicU8,
    /// `maxclients`: how many clients may be connected at once, past which
    /// a connection is refused.
    maxclients: AtomicU32,
    /// `timeout`: seconds a normal client may be idle before it is closed,
    /// or 0 for ever.
    timeout: AtomicU32,
    /// `loading-process-events-interval-bytes`: how many bytes of a
    /// dataset load before clients are served again.
    loading_process_events_interval_bytes: AtomicU64,
    /// `key-load-delay`, Redis' test hook: microseconds to wait after
    /// each key a dataset load reads, or, if negative, one microsecond
    /// once in that many keys on average.
    key_load_delay: AtomicI32,
}

/// Redis' default `maxclients`.
pub const DEFAULT_MAXCLIENTS: u32 = 10_000;

/// `repl-diskless-load`: how a replica loads the snapshot of a full sync,
/// as Redis' `REPL_DISKLESS_LOAD_*`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisklessLoad {
    /// Written to the RDB file, then loaded from it.
    Disabled,
    /// As `Flushdb` while the dataset is empty, otherwise as `Disabled`.
    OnEmptyDb,
    /// Read from the socket into memory, and swapped in for the dataset
    /// only once it has loaded, which stays as it was if the sync fails.
    Swapdb,
    /// Read from the socket into memory and loaded, once the dataset is
    /// flushed.
    Flushdb,
}

impl DisklessLoad {
    /// In Redis' order, which its error lists them in.
    pub const ALL: [DisklessLoad; 4] =
        [Self::Disabled, Self::OnEmptyDb, Self::Swapdb, Self::Flushdb];
    /// The names `CONFIG SET` takes, in the order of [`DisklessLoad::ALL`].
    pub const NAMES: [&'static str; 4] = ["disabled", "on-empty-db", "swapdb", "flushdb"];

    #[must_use]
    pub fn name(self) -> &'static str {
        Self::NAMES[self as usize]
    }

    /// The mode named `name`, in any case.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::NAMES
            .iter()
            .position(|known| known.eq_ignore_ascii_case(name))
            .map(|i| Self::ALL[i])
    }
}

/// One class's output limits, each read on its own: a check that runs
/// as `CONFIG SET` changes them may see some old and some new.
struct OutputLimitCell {
    hard: AtomicUsize,
    soft: AtomicUsize,
    soft_seconds: AtomicU64,
}

impl OutputLimitCell {
    fn new(limit: OutputLimit) -> Self {
        Self {
            hard: AtomicUsize::new(limit.hard),
            soft: AtomicUsize::new(limit.soft),
            soft_seconds: AtomicU64::new(limit.soft_time.as_secs()),
        }
    }
}

/// A `save` rule, as Redis' `saveparam`: save once `changes` writes are
/// unsaved and the last save is more than `seconds` old.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SaveRule {
    pub seconds: i64,
    /// An `int`, as in Redis, which keeps the low 32 bits of a larger
    /// value given.
    pub changes: i32,
}

/// Redis' default `save`: `3600 1 300 100 60 10000`.
const DEFAULT_SAVE_RULES: [SaveRule; 3] = [
    SaveRule {
        seconds: 3600,
        changes: 1,
    },
    SaveRule {
        seconds: 300,
        changes: 100,
    },
    SaveRule {
        seconds: 60,
        changes: 10000,
    },
];

/// The rules `words` give, as Redis' `setConfigSaveOption` reads them: a
/// single empty word for none, or pairs of seconds, at least 1, and
/// changes, at least 0, each a whole `strtoll` number. `None` if they are
/// not, which Redis reports as "Invalid save parameters".
#[must_use]
pub fn parse_save_rules(words: &[&[u8]]) -> Option<Vec<SaveRule>> {
    if let [word] = words {
        if word.is_empty() {
            return Some(Vec::new());
        }
    }
    let (pairs, odd) = words.as_chunks::<2>();
    if !odd.is_empty() {
        return None;
    }
    pairs
        .iter()
        .map(|[seconds, changes]| {
            let seconds = strtoll_whole(seconds).filter(|&n| n >= 1)?;
            let changes = strtoll_whole(changes).filter(|&n| n >= 0)?;
            // Truncated to an `int`, as Redis stores it.
            #[allow(clippy::cast_possible_truncation)]
            let changes = changes as i32;
            Some(SaveRule { seconds, changes })
        })
        .collect()
}

/// `rules` as `CONFIG GET save` shows them, as Redis'
/// `getConfigSaveOption`: each rule's seconds and changes, all separated
/// by spaces.
#[must_use]
pub fn save_rules_text(rules: &[SaveRule]) -> String {
    rules
        .iter()
        .map(|rule| format!("{} {}", rule.seconds, rule.changes))
        .collect::<Vec<_>>()
        .join(" ")
}

/// `word` as C's `strtoll` reads it in base 10, if it reads all of it up
/// to any NUL, as Redis checks with `eptr[0] == '\0'`: leading white
/// space and a sign are allowed, and a value out of range saturates. An
/// empty word reads as 0, as `strtoll` leaves the end pointer at its NUL.
fn strtoll_whole(word: &[u8]) -> Option<i64> {
    let word = word.split(|&b| b == 0).next().unwrap_or_default();
    if word.is_empty() {
        return Some(0);
    }
    let start = word
        .iter()
        .position(|&b| !matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r'))?;
    match &word[start..] {
        [b'-', digits @ ..] => parse_digits(digits, true),
        [b'+', digits @ ..] | digits => parse_digits(digits, false),
    }
}

/// `digits`, all of them ASCII digits and at least one, negated if
/// `negative`, saturating as `strtoll` does.
fn parse_digits(digits: &[u8], negative: bool) -> Option<i64> {
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut n: i64 = 0;
    for &d in digits {
        let d = i64::from(d - b'0');
        n = if negative {
            n.checked_mul(10).and_then(|n| n.checked_sub(d))
        } else {
            n.checked_mul(10).and_then(|n| n.checked_add(d))
        }
        .unwrap_or(if negative { i64::MIN } else { i64::MAX });
    }
    Some(n)
}

/// Redis' default `auto-aof-rewrite-percentage`.
const DEFAULT_AUTO_AOF_REWRITE_PERCENTAGE: u32 = 100;
/// Redis' default `auto-aof-rewrite-min-size`: 64 MiB.
const DEFAULT_AUTO_AOF_REWRITE_MIN_SIZE: u64 = 64 * 1024 * 1024;
/// Redis' default `replica-priority`.
const DEFAULT_REPLICA_PRIORITY: u32 = 100;

/// Redis' default `loading-process-events-interval-bytes`.
pub(crate) const DEFAULT_LOADING_INTERVAL_BYTES: u64 = 512 * 1024;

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
            output_limits: ClientClass::ALL
                .map(|class| OutputLimitCell::new(class.default_limit())),
            save_rules: Mutex::new(DEFAULT_SAVE_RULES.to_vec()),
            notify_keyspace_events: AtomicU32::new(Classes::NONE.bits()),
            replica_ignore_disk_write_errors: AtomicBool::new(false),
            replica_priority: AtomicU32::new(DEFAULT_REPLICA_PRIORITY),
            replica_read_only: AtomicBool::new(true),
            replica_announced: AtomicBool::new(true),
            stop_writes_on_bgsave_error: AtomicBool::new(true),
            rdb_del_sync_files: AtomicBool::new(false),
            shutdown_on_sigint: AtomicU8::new(0),
            shutdown_on_sigterm: AtomicU8::new(0),
            repl_diskless_load: AtomicU8::new(DisklessLoad::Disabled as u8),
            maxclients: AtomicU32::new(DEFAULT_MAXCLIENTS),
            timeout: AtomicU32::new(0),
            loading_process_events_interval_bytes: AtomicU64::new(DEFAULT_LOADING_INTERVAL_BYTES),
            key_load_delay: AtomicI32::new(0),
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

    /// The output limits for `class`: `client-output-buffer-limit`.
    #[must_use]
    pub fn output_limit(&self, class: ClientClass) -> OutputLimit {
        let cell = &self.output_limits[class as usize];
        OutputLimit {
            hard: cell.hard.load(Ordering::Relaxed),
            soft: cell.soft.load(Ordering::Relaxed),
            soft_time: Duration::from_secs(cell.soft_seconds.load(Ordering::Relaxed)),
        }
    }

    /// Set the output limits for `class`, which each client of it is
    /// next checked against. The caller tells the replication hub too:
    /// see [`ReplicationHub::set_replica_output_limit`].
    ///
    /// [`ReplicationHub::set_replica_output_limit`]: crate::network::ReplicationHub::set_replica_output_limit
    pub fn set_output_limit(&self, class: ClientClass, limit: OutputLimit) {
        let cell = &self.output_limits[class as usize];
        cell.hard.store(limit.hard, Ordering::Relaxed);
        cell.soft.store(limit.soft, Ordering::Relaxed);
        cell.soft_seconds
            .store(limit.soft_time.as_secs(), Ordering::Relaxed);
    }

    /// `notify-keyspace-events`: the keyspace notifications to publish.
    #[must_use]
    pub fn notify_keyspace_events(&self) -> Classes {
        Classes::from_bits(self.notify_keyspace_events.load(Ordering::Relaxed))
    }

    /// Set `notify-keyspace-events`, which the next event reads.
    pub fn set_notify_keyspace_events(&self, classes: Classes) {
        self.notify_keyspace_events
            .store(classes.bits(), Ordering::Relaxed);
    }

    /// `replica-ignore-disk-write-errors`.
    #[must_use]
    pub fn replica_ignore_disk_write_errors(&self) -> bool {
        self.replica_ignore_disk_write_errors
            .load(Ordering::Relaxed)
    }

    /// Set `replica-ignore-disk-write-errors`, which the leader's next
    /// write reads.
    pub fn set_replica_ignore_disk_write_errors(&self, on: bool) {
        self.replica_ignore_disk_write_errors
            .store(on, Ordering::Relaxed);
    }

    /// `save`.
    #[must_use]
    pub fn save_rules(&self) -> Vec<SaveRule> {
        self.save_rules
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Set `save`, which the cron's next check reads.
    pub fn set_save_rules(&self, rules: Vec<SaveRule>) {
        *self
            .save_rules
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = rules;
    }

    /// `stop-writes-on-bgsave-error`.
    #[must_use]
    pub fn stop_writes_on_bgsave_error(&self) -> bool {
        self.stop_writes_on_bgsave_error.load(Ordering::Relaxed)
    }

    /// Set `stop-writes-on-bgsave-error`, which the next write checks.
    pub fn set_stop_writes_on_bgsave_error(&self, on: bool) {
        self.stop_writes_on_bgsave_error
            .store(on, Ordering::Relaxed);
    }

    /// `replica-priority`.
    #[must_use]
    pub fn replica_priority(&self) -> u32 {
        self.replica_priority.load(Ordering::Relaxed)
    }

    /// `maxclients`.
    #[must_use]
    pub fn maxclients(&self) -> u32 {
        self.maxclients.load(Ordering::Relaxed)
    }

    /// Set `maxclients`, as it is: see [`crate::network::update_maxclients`]
    /// for what the open files limit allows.
    pub fn set_maxclients(&self, maxclients: u32) {
        self.maxclients.store(maxclients, Ordering::Relaxed);
    }

    /// `timeout`, in seconds.
    #[must_use]
    pub fn timeout(&self) -> u32 {
        self.timeout.load(Ordering::Relaxed)
    }

    /// Set `timeout`, which the cron's next check reads.
    pub fn set_timeout(&self, seconds: u32) {
        self.timeout.store(seconds, Ordering::Relaxed);
    }

    /// Set `replica-priority`.
    pub fn set_replica_priority(&self, priority: u32) {
        self.replica_priority.store(priority, Ordering::Relaxed);
    }

    /// `replica-read-only`.
    #[must_use]
    pub fn replica_read_only(&self) -> bool {
        self.replica_read_only.load(Ordering::Relaxed)
    }

    /// Set `replica-read-only`.
    pub fn set_replica_read_only(&self, on: bool) {
        self.replica_read_only.store(on, Ordering::Relaxed);
    }

    /// `replica-announced`.
    #[must_use]
    pub fn replica_announced(&self) -> bool {
        self.replica_announced.load(Ordering::Relaxed)
    }

    /// Set `replica-announced`.
    pub fn set_replica_announced(&self, on: bool) {
        self.replica_announced.store(on, Ordering::Relaxed);
    }

    /// `rdb-del-sync-files`.
    #[must_use]
    pub fn rdb_del_sync_files(&self) -> bool {
        self.rdb_del_sync_files.load(Ordering::Relaxed)
    }

    /// Set `rdb-del-sync-files`.
    pub fn set_rdb_del_sync_files(&self, on: bool) {
        self.rdb_del_sync_files.store(on, Ordering::Relaxed);
    }

    /// The flags a SIGINT shuts down with.
    pub fn shutdown_on_sigint(&self) -> ShutdownFlags {
        ShutdownFlags::from_bits(self.shutdown_on_sigint.load(Ordering::Relaxed))
    }

    /// Change the flags a SIGINT shuts down with.
    pub fn set_shutdown_on_sigint(&self, flags: ShutdownFlags) {
        self.shutdown_on_sigint
            .store(flags.bits(), Ordering::Relaxed);
    }

    /// The flags a SIGTERM shuts down with.
    pub fn shutdown_on_sigterm(&self) -> ShutdownFlags {
        ShutdownFlags::from_bits(self.shutdown_on_sigterm.load(Ordering::Relaxed))
    }

    /// Change the flags a SIGTERM shuts down with.
    pub fn set_shutdown_on_sigterm(&self, flags: ShutdownFlags) {
        self.shutdown_on_sigterm
            .store(flags.bits(), Ordering::Relaxed);
    }

    /// `repl-diskless-load`, which the next full sync takes.
    #[must_use]
    pub fn repl_diskless_load(&self) -> DisklessLoad {
        DisklessLoad::ALL[usize::from(self.repl_diskless_load.load(Ordering::Relaxed))]
    }

    /// Set `repl-diskless-load`.
    pub fn set_repl_diskless_load(&self, mode: DisklessLoad) {
        self.repl_diskless_load.store(mode as u8, Ordering::Relaxed);
    }

    /// `loading-process-events-interval-bytes`.
    #[must_use]
    pub fn loading_process_events_interval_bytes(&self) -> u64 {
        self.loading_process_events_interval_bytes
            .load(Ordering::Relaxed)
    }

    /// Set `loading-process-events-interval-bytes`.
    pub fn set_loading_process_events_interval_bytes(&self, bytes: u64) {
        self.loading_process_events_interval_bytes
            .store(bytes, Ordering::Relaxed);
    }

    /// `key-load-delay`.
    #[must_use]
    pub fn key_load_delay(&self) -> i32 {
        self.key_load_delay.load(Ordering::Relaxed)
    }

    /// Set `key-load-delay`.
    pub fn set_key_load_delay(&self, delay: i32) {
        self.key_load_delay.store(delay, Ordering::Relaxed);
    }

    /// Whether any `save` rule is set: Redis' `saveparamslen > 0`.
    #[must_use]
    pub fn saves(&self) -> bool {
        !self
            .save_rules
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(words: &[&str]) -> Option<String> {
        let words: Vec<&[u8]> = words.iter().map(|word| word.as_bytes()).collect();
        parse_save_rules(&words).map(|rules| save_rules_text(&rules))
    }

    #[test]
    fn the_default_save_rules_are_redis_defaults() {
        assert_eq!(
            save_rules_text(&Live::default().save_rules()),
            "3600 1 300 100 60 10000"
        );
    }

    /// As Redis' `setConfigSaveOption` reads them, with `strtoll`.
    #[test]
    fn save_rules_read_as_redis_reads_them() {
        let cases: &[(&[&str], Option<&str>)] = &[
            (&[""], Some("")),
            (&[], Some("")),
            (&["10", "1"], Some("10 1")),
            (&["1", "2", "3", "4"], Some("1 2 3 4")),
            (&["+5", "+6"], Some("5 6")),
            (&["\t5", " 6"], Some("5 6")),
            (&["1", "-0"], Some("1 0")),
            // An empty word reads as 0, which only changes may be.
            (&["10", ""], Some("10 0")),
            (&["", "1"], None),
            // Up to a NUL, as C reads it.
            (&["5", "1\0x"], Some("5 1")),
            // Changes are an `int`; seconds saturate.
            (&["1", "4294967295"], Some("1 -1")),
            (&["1", "4294967296"], Some("1 0")),
            (
                &["99999999999999999999", "1"],
                Some("9223372036854775807 1"),
            ),
            (&["10"], None),
            (&["1", "2", "3"], None),
            (&["0", "1"], None),
            (&["-1", "1"], None),
            (&["1", "-1"], None),
            (&["5", "1x"], None),
            (&["5", "1 "], None),
            (&["1", "1.5"], None),
            (&["1", "0x10"], None),
            (&["1", "-"], None),
            (&["1", " "], None),
        ];
        for &(words, expected) in cases {
            assert_eq!(parsed(words).as_deref(), expected, "{words:?}");
        }
    }
}
