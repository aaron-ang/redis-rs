//! `INFO commandstats` and `unexpected_error_replies`: how often each
//! command ran, how long it took, and how often it was refused or failed,
//! as Redis' `call()` and `rejectCommand` count them.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    time::Duration,
};

use super::info::{fixed2, Info};

/// One command's counts, as Redis keeps them in its `redisCommand`.
#[derive(Clone, Copy, Default)]
struct Stat {
    calls: u64,
    usec: u64,
    rejected: u64,
    failed: u64,
    /// Calls put in the slow log, their total and longest time.
    slowlog_count: u64,
    slowlog_usec_sum: u64,
    slowlog_usec_max: u64,
}

/// Whole microseconds, as Redis adds `ustime()` differences.
fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// Microseconds as milliseconds with two decimals.
#[allow(clippy::cast_precision_loss)]
fn millis(usec: u64) -> String {
    format!("{:.2}", usec as f64 / 1000.0)
}

/// The counts of each command, by its full name, such as `config|get`.
#[derive(Default)]
pub struct CommandStats {
    stats: RefCell<BTreeMap<&'static str, Stat>>,
    /// Errors replied to the leader's link, or to commands loaded from
    /// the AOF, as Redis' `stat_unexpected_error_replies`.
    unexpected_errors: Cell<u64>,
}

impl CommandStats {
    /// The command named `name` ran for `duration`, and `failed` if it
    /// replied with an error, as Redis' `call()` counts it.
    pub fn called(&self, name: &'static str, duration: Duration, failed: bool) {
        let mut stats = self.stats.borrow_mut();
        let stat = stats.entry(name).or_default();
        stat.calls += 1;
        stat.usec += micros(duration);
        if failed {
            stat.failed += 1;
        }
    }

    /// The command named `name` was refused before it ran, as Redis'
    /// `rejectCommand` counts it.
    pub fn rejected(&self, name: &'static str) {
        self.stats.borrow_mut().entry(name).or_default().rejected += 1;
    }

    /// The command named `name` was put in the slow log, taking
    /// `duration`, as Redis' `slowlogPushCurrentCommand` counts it.
    pub fn slowlogged(&self, name: &'static str, duration: Duration) {
        let mut stats = self.stats.borrow_mut();
        let stat = stats.entry(name).or_default();
        let usec = micros(duration);
        stat.slowlog_count += 1;
        stat.slowlog_usec_sum += usec;
        stat.slowlog_usec_max = stat.slowlog_usec_max.max(usec);
    }

    /// An error was replied to the leader's link.
    pub fn unexpected_error(&self) {
        self.add_unexpected_errors(1);
    }

    /// `count` commands loaded from the AOF failed.
    pub fn add_unexpected_errors(&self, count: u64) {
        self.unexpected_errors
            .set(self.unexpected_errors.get() + count);
    }

    #[must_use]
    pub fn unexpected_errors(&self) -> u64 {
        self.unexpected_errors.get()
    }

    /// Forget every count, as `CONFIG RESETSTAT` does.
    pub fn reset(&self) {
        self.stats.borrow_mut().clear();
        self.unexpected_errors.set(0);
    }

    /// The `cmdstat_` fields, one for each command counted, as Redis'
    /// `genRedisInfoString` writes them. Redis lists them in its command
    /// table's hash order, which changes with each start; here by name.
    pub(super) fn info(&self, info: &mut Info) {
        for (name, stat) in self.stats.borrow().iter() {
            #[allow(clippy::cast_precision_loss)]
            let per_call = if stat.calls == 0 {
                0.0
            } else {
                // As Redis divides in `float`.
                stat.usec as f32 / stat.calls as f32
            };
            // The slow log counts only once one is logged, as Redis.
            let slowlog = if stat.slowlog_count == 0 {
                String::new()
            } else {
                format!(
                    ",slowlog_count={},slowlog_time_ms_sum={},slowlog_time_ms_max={}",
                    stat.slowlog_count,
                    millis(stat.slowlog_usec_sum),
                    millis(stat.slowlog_usec_max)
                )
            };
            info.field(
                &format!("cmdstat_{name}"),
                format_args!(
                    "calls={},usec={},usec_per_call={},rejected_calls={},failed_calls={}{slowlog}",
                    stat.calls,
                    stat.usec,
                    fixed2(per_call),
                    stat.rejected,
                    stat.failed
                ),
            );
        }
    }
}
