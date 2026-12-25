//! The counts behind `INFO commandstats` and `INFO errorstats`, and the error
//! and slow log totals of `INFO stats`.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    time::Duration,
};

use super::aof::Replayed;
use super::by_name::ByName;
use super::info::{self, Info};

/// Redis' `ERROR_STATS_NUMBER`. One more code stops the counting by code until
/// `CONFIG RESETSTAT`.
const ERROR_CODES: usize = 128;

/// The reply's first word, if a space ends it within the first 32 bytes, or
/// else `ERR`. Redis counts the reply's `-`, which `message` lacks.
fn error_code(message: &str) -> &str {
    match message.bytes().take(31).position(|b| b == b' ') {
        Some(end) => &message[..end],
        None => "ERR",
    }
}

#[derive(Clone, Copy, Default)]
struct Stat {
    calls: u64,
    usec: u64,
    rejected: u64,
    failed: u64,
    slowlog: Slowlogged,
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

#[allow(clippy::cast_precision_loss)]
fn millis(usec: u64) -> String {
    format!("{:.2}", usec as f64 / 1000.0)
}

/// Keyed by the command's full name, such as `config|get`.
#[derive(Default)]
pub struct CommandStats {
    stats: RefCell<ByName<Stat>>,
    /// Errors replied to the leader's link or to commands loaded from the AOF.
    unexpected_errors: Cell<u64>,
    total_errors: Cell<u64>,
    /// By code.
    errors: RefCell<BTreeMap<String, u64>>,
    /// Set once more than [`ERROR_CODES`] codes were seen.
    errors_disabled: Cell<bool>,
    /// Server-wide.
    slowlogged: Cell<Slowlogged>,
}

#[derive(Clone, Copy, Default)]
struct Slowlogged {
    count: u64,
    usec_sum: u64,
    usec_max: u64,
}

impl Slowlogged {
    fn add(&mut self, usec: u64) {
        self.count += 1;
        self.usec_sum += usec;
        self.usec_max = self.usec_max.max(usec);
    }
}

impl CommandStats {
    pub fn called(&self, name: &'static str, duration: Duration, failed: bool) {
        let mut stats = self.stats.borrow_mut();
        let stat = stats.entry(name);
        stat.calls += 1;
        stat.usec += micros(duration);
        if failed {
            stat.failed += 1;
        }
    }

    /// The command was refused before it ran.
    pub fn rejected(&self, name: &'static str) {
        self.stats.borrow_mut().entry(name).rejected += 1;
    }

    pub fn slowlogged(&self, name: &'static str, duration: Duration) {
        let usec = micros(duration);
        let mut stats = self.stats.borrow_mut();
        stats.entry(name).slowlog.add(usec);
        let mut all = self.slowlogged.get();
        all.add(usec);
        self.slowlogged.set(all);
    }

    /// Count a failure without a call: the call was counted already (a sync
    /// refused late), or never is (a command of a block in the AOF).
    pub fn failed_uncalled(&self, name: &'static str) {
        self.stats.borrow_mut().entry(name).failed += 1;
    }

    pub fn error_replied(&self, message: &str) {
        self.total_errors.set(self.total_errors.get() + 1);
        let code = error_code(message);
        let mut errors = self.errors.borrow_mut();
        // Looked up before checking `errors_disabled`, as Redis does: a reply
        // whose code is `ERRORSTATS_DISABLED` still counts.
        if let Some(count) = errors.get_mut(code) {
            *count += 1;
            return;
        }
        if self.errors_disabled.get() {
            return;
        }
        if errors.len() >= ERROR_CODES {
            let codes: Vec<&str> = errors.keys().map(String::as_str).collect();
            eprintln!(
                "Errorstats stopped adding new errors because the number of errors reached \
                 the limit, may be misuse of lua error_reply, please check INFO ERRORSTATS, \
                 this can be re-enabled via CONFIG RESETSTAT."
            );
            eprintln!("Current errors code list: {}", codes.join(", "));
            errors.clear();
            errors.insert("ERRORSTATS_DISABLED".to_owned(), 1);
            self.errors_disabled.set(true);
            return;
        }
        errors.insert(code.to_owned(), 1);
    }

    /// For an error replied to the leader's link or to a command loaded from
    /// the AOF.
    pub fn unexpected_error(&self, message: &str) {
        self.unexpected_errors.set(self.unexpected_errors.get() + 1);
        self.error_replied(message);
    }

    pub fn loaded(&self, replayed: &Replayed) {
        for message in &replayed.errors {
            self.unexpected_error(message);
        }
        for &name in &replayed.failed_in_blocks {
            self.failed_uncalled(name);
        }
    }

    #[must_use]
    pub fn total_errors(&self) -> u64 {
        self.total_errors.get()
    }

    #[must_use]
    pub fn unexpected_errors(&self) -> u64 {
        self.unexpected_errors.get()
    }

    pub fn reset(&self) {
        self.stats.take();
        self.unexpected_errors.set(0);
        self.total_errors.set(0);
        self.errors.borrow_mut().clear();
        self.errors_disabled.set(false);
        self.slowlogged.take();
    }

    pub(super) fn slowlog_info(&self, info: &mut Info) {
        let all = self.slowlogged.get();
        info.field("slowlog_commands_count", all.count);
        info.field("slowlog_commands_time_ms_max", millis(all.usec_max));
        info.field("slowlog_commands_time_ms_sum", millis(all.usec_sum));
    }

    pub(super) fn errors_info(&self, info: &mut Info) {
        for (code, count) in self.errors.borrow().iter() {
            info.field(&format!("errorstat_{code}"), format_args!("count={count}"));
        }
    }

    /// Listed by name. Redis' order follows a hash that changes with each
    /// start.
    pub(super) fn info(&self, info: &mut Info) {
        for (name, stat) in self.stats.borrow().iter() {
            #[allow(clippy::cast_precision_loss)]
            let per_call = if stat.calls == 0 {
                0.0
            } else {
                // Redis divides in `float`.
                stat.usec as f32 / stat.calls as f32
            };
            // As in Redis, shown only once a call is in the slow log.
            let slowlog = if stat.slowlog.count == 0 {
                String::new()
            } else {
                format!(
                    ",slowlog_count={},slowlog_time_ms_sum={},slowlog_time_ms_max={}",
                    stat.slowlog.count,
                    millis(stat.slowlog.usec_sum),
                    millis(stat.slowlog.usec_max)
                )
            };
            info.field(
                &format!("cmdstat_{name}"),
                format_args!(
                    "calls={},usec={},usec_per_call={},rejected_calls={},failed_calls={}{slowlog}",
                    stat.calls,
                    stat.usec,
                    info::fixed2(per_call),
                    stat.rejected,
                    stat.failed
                ),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn codes(stats: &CommandStats) -> Vec<(String, u64)> {
        stats
            .errors
            .borrow()
            .iter()
            .map(|(code, &count)| (code.clone(), count))
            .collect()
    }

    #[test]
    fn an_error_counts_under_its_first_word_if_short() {
        for (message, code) in [
            ("WRONGTYPE Operation against a key", "WRONGTYPE"),
            ("ERR syntax error", "ERR"),
            ("NOAUTH Authentication required.", "NOAUTH"),
            ("NOSPACE", "ERR"),
            ("", "ERR"),
            (" leading space", ""),
            // Thirty bytes, then the space, at the reply's 32nd byte.
            (
                "ABCDEFGHIJKLMNOPQRSTUVWXYZ1234 x",
                "ABCDEFGHIJKLMNOPQRSTUVWXYZ1234",
            ),
            ("ABCDEFGHIJKLMNOPQRSTUVWXYZ12345 x", "ERR"),
        ] {
            assert_eq!(error_code(message), code, "{message:?}");
        }
    }

    #[test]
    fn too_many_codes_stop_the_counting_by_code_until_reset() {
        let stats = CommandStats::default();
        for i in 0..ERROR_CODES {
            stats.error_replied(&format!("E{i:03} failed"));
        }
        stats.error_replied("E000 again");
        assert_eq!(codes(&stats).len(), ERROR_CODES);
        assert_eq!(codes(&stats)[0], ("E000".to_owned(), 2));
        stats.error_replied("NEW one too many");
        assert_eq!(codes(&stats), [("ERRORSTATS_DISABLED".to_owned(), 1)]);
        stats.error_replied("ERR still counted in the total");
        stats.error_replied("NEWER not by code");
        assert_eq!(codes(&stats), [("ERRORSTATS_DISABLED".to_owned(), 1)]);
        // Redis finds the code before it checks that counting is off.
        stats.error_replied("ERRORSTATS_DISABLED as a code");
        assert_eq!(codes(&stats), [("ERRORSTATS_DISABLED".to_owned(), 2)]);
        assert_eq!(stats.total_errors(), 133);
        stats.reset();
        assert_eq!(stats.total_errors(), 0);
        stats.error_replied("ERR counted again");
        assert_eq!(codes(&stats), [("ERR".to_owned(), 1)]);
    }
}
