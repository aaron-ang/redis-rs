//! The bytes the server reads from and writes to its sockets, for `INFO
//! stats`: `total_net_input_bytes`, `total_net_output_bytes`, their
//! replication shares, and the rates Redis' `trackInstantaneousMetric`
//! samples from them, and from the commands run.

use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// How the bytes of one direction of a connection count, as Redis tells
/// them apart by the client they are read for or written to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum NetClass {
    /// Not at all, as the bytes of a replica's sync handshake, which Redis
    /// reads and writes past its clients.
    Uncounted = 0,
    /// As a client's: Redis' `stat_net_input_bytes` and
    /// `stat_net_output_bytes`.
    Normal = 1,
    /// As replication's: what a replica reads from its leader, and what a
    /// leader writes to its replicas, Redis' `stat_net_repl_input_bytes`
    /// and `stat_net_repl_output_bytes`.
    Replication = 2,
}

impl NetClass {
    fn from_u8(class: u8) -> Self {
        match class {
            1 => NetClass::Normal,
            2 => NetClass::Replication,
            _ => NetClass::Uncounted,
        }
    }
}

/// A class kept where any thread may change or read it.
#[derive(Debug)]
pub struct AtomicNetClass(AtomicU8);

impl AtomicNetClass {
    #[must_use]
    pub const fn new(class: NetClass) -> Self {
        Self(AtomicU8::new(class as u8))
    }

    #[must_use]
    pub fn get(&self) -> NetClass {
        NetClass::from_u8(self.0.load(Ordering::Relaxed))
    }

    /// Set `class`, returning the one before.
    pub fn replace(&self, class: NetClass) -> NetClass {
        NetClass::from_u8(self.0.swap(class as u8, Ordering::Relaxed))
    }
}

/// The bytes read and written, by class, which the I/O threads add to.
#[derive(Debug, Default)]
pub struct NetCounts {
    input: AtomicU64,
    output: AtomicU64,
    repl_input: AtomicU64,
    repl_output: AtomicU64,
}

impl NetCounts {
    fn input(&self, class: NetClass) -> Option<&AtomicU64> {
        match class {
            NetClass::Uncounted => None,
            NetClass::Normal => Some(&self.input),
            NetClass::Replication => Some(&self.repl_input),
        }
    }

    fn output(&self, class: NetClass) -> Option<&AtomicU64> {
        match class {
            NetClass::Uncounted => None,
            NetClass::Normal => Some(&self.output),
            NetClass::Replication => Some(&self.repl_output),
        }
    }

    /// `bytes` were read, counting as `class`.
    pub fn read(&self, class: NetClass, bytes: usize) {
        if let Some(count) = self.input(class) {
            count.fetch_add(bytes as u64, Ordering::Relaxed);
        }
    }

    /// `bytes` read before, counted as `from`, count as `to` instead.
    pub fn reclass_read(&self, from: NetClass, to: NetClass, bytes: usize) {
        if from == to || bytes == 0 {
            return;
        }
        if let Some(count) = self.input(from) {
            // Saturating, as a reset may have dropped them since.
            count.update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                count.saturating_sub(bytes as u64)
            });
        }
        self.read(to, bytes);
    }

    /// `bytes` were written, counting as `class`.
    pub fn wrote(&self, class: NetClass, bytes: usize) {
        if let Some(count) = self.output(class) {
            count.fetch_add(bytes as u64, Ordering::Relaxed);
        }
    }

    fn get(count: &AtomicU64) -> u64 {
        count.load(Ordering::Relaxed)
    }
}

/// Redis' `STATS_METRIC_SAMPLES`: the rates are the mean of this many.
const SAMPLES: usize = 16;

/// One rate, as Redis' `inst_metric`: the last samples taken, each the
/// rate per second since the one before.
#[derive(Clone, Copy, Default)]
struct Metric {
    samples: [u64; SAMPLES],
    idx: usize,
    /// When, in microseconds since the stats began, and at what total, the
    /// last sample was taken; none since a reset.
    last: Option<(u64, u64)>,
}

impl Metric {
    /// As Redis' `trackInstantaneousMetric`, with its time in microseconds
    /// and a rate per second.
    fn track(&mut self, value: u64, at_us: u64) {
        if let Some((last_at, last_value)) = self.last {
            let base = at_us.saturating_sub(last_at);
            let delta = value.saturating_sub(last_value);
            self.samples[self.idx] = if base > 0 {
                u64::try_from(u128::from(delta) * 1_000_000 / u128::from(base)).unwrap_or(u64::MAX)
            } else {
                0
            };
            self.idx = (self.idx + 1) % SAMPLES;
        }
        self.last = Some((at_us, value));
    }

    /// As Redis' `getInstantaneousMetric`: the mean of the samples, in
    /// whole units a second.
    fn rate(&self) -> u64 {
        self.samples.iter().sum::<u64>() / SAMPLES as u64
    }
}

/// The rates `INFO stats` gives: of the commands run, of all input and
/// output, and of replication's.
#[derive(Clone, Copy, Default)]
struct Rates {
    /// Redis' `STATS_METRIC_COMMAND`.
    commands: Metric,
    input: Metric,
    output: Metric,
    repl_input: Metric,
    repl_output: Metric,
}

/// The network statistics of `INFO stats`.
pub struct NetStats {
    counts: Arc<NetCounts>,
    rates: RefCell<Rates>,
    began: Instant,
}

impl Default for NetStats {
    fn default() -> Self {
        Self {
            counts: Arc::default(),
            rates: RefCell::default(),
            began: Instant::now(),
        }
    }
}

/// The totals `INFO stats` gives, in its order.
pub struct NetTotals {
    pub input: u64,
    pub output: u64,
    pub repl_input: u64,
    pub repl_output: u64,
}

impl NetStats {
    /// Where the connections count their bytes.
    #[must_use]
    pub fn counts(&self) -> Arc<NetCounts> {
        Arc::clone(&self.counts)
    }

    /// The totals, replication's included in all input and output, as
    /// Redis' `INFO` adds them.
    #[must_use]
    pub fn totals(&self) -> NetTotals {
        let counts = &self.counts;
        let repl_input = NetCounts::get(&counts.repl_input);
        let repl_output = NetCounts::get(&counts.repl_output);
        NetTotals {
            input: NetCounts::get(&counts.input) + repl_input,
            output: NetCounts::get(&counts.output) + repl_output,
            repl_input,
            repl_output,
        }
    }

    /// Take a sample of each rate, as Redis' `serverCron` does every
    /// 100 milliseconds, with `commands` the commands run so far.
    pub fn sample(&self, commands: u64) {
        let at = u64::try_from(self.began.elapsed().as_micros()).unwrap_or(u64::MAX);
        let totals = self.totals();
        let mut rates = self.rates.borrow_mut();
        rates.commands.track(commands, at);
        rates.input.track(totals.input, at);
        rates.output.track(totals.output, at);
        rates.repl_input.track(totals.repl_input, at);
        rates.repl_output.track(totals.repl_output, at);
    }

    /// The commands run per second, Redis' `instantaneous_ops_per_sec`.
    #[must_use]
    pub fn ops_per_sec(&self) -> u64 {
        self.rates.borrow().commands.rate()
    }

    /// The rates in bytes per second: input, output, and replication's
    /// input and output.
    #[must_use]
    pub fn rates(&self) -> [u64; 4] {
        let rates = self.rates.borrow();
        [
            rates.input.rate(),
            rates.output.rate(),
            rates.repl_input.rate(),
            rates.repl_output.rate(),
        ]
    }

    /// Count from zero again, the rates too, as `CONFIG RESETSTAT` does.
    pub fn reset(&self) {
        let counts = &self.counts;
        for count in [
            &counts.input,
            &counts.output,
            &counts.repl_input,
            &counts.repl_output,
        ] {
            count.store(0, Ordering::Relaxed);
        }
        *self.rates.borrow_mut() = Rates::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rate_is_the_mean_of_the_last_samples() {
        let mut metric = Metric::default();
        // The first sample only sets where the next counts from.
        metric.track(1000, 1_000_000);
        assert_eq!(metric.rate(), 0);
        // 1600 bytes in a tenth of a second: 16000 a second, a sixteenth
        // of it in the mean of one sample.
        metric.track(2600, 1_100_000);
        assert_eq!(metric.rate(), 1000);
        for i in 2..=SAMPLES as u64 {
            metric.track(1000 + 1600 * i, 1_000_000 + 100_000 * i);
        }
        assert_eq!(metric.rate(), 16000);
        // The oldest sample makes way.
        metric.track(1000 + 1600 * 16, 1_000_000 + 100_000 * 17);
        assert_eq!(metric.rate(), 15000);
    }

    #[test]
    fn bytes_read_move_between_classes() {
        let counts = NetCounts::default();
        counts.read(NetClass::Uncounted, 10);
        counts.read(NetClass::Normal, 5);
        counts.reclass_read(NetClass::Uncounted, NetClass::Replication, 3);
        counts.reclass_read(NetClass::Normal, NetClass::Replication, 2);
        assert_eq!(NetCounts::get(&counts.input), 3);
        assert_eq!(NetCounts::get(&counts.repl_input), 5);
        counts.wrote(NetClass::Replication, 7);
        counts.wrote(NetClass::Uncounted, 7);
        assert_eq!(NetCounts::get(&counts.output), 0);
        assert_eq!(NetCounts::get(&counts.repl_output), 7);
    }
}
