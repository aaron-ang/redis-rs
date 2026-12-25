//! The latency monitor, as Redis' `latency.c`: the latest latency spikes of
//! each event class, and a histogram of every command's latency.

use std::cell::{Cell, RefCell};
use std::fmt::Write as _;
use std::time::Duration;

use anyhow::{bail, Result};
use bytes::Bytes;
use strum::VariantArray;

use crate::commands::{self, CommandSpec};
use crate::network::resp::Value;
use crate::types::Command;

use super::args::Args;
use super::by_name::ByName;
use super::settings;
use super::slowlog::{self, SlowLog};

/// How many samples each event class keeps, as Redis' `LATENCY_TS_LEN`.
const SAMPLES: usize = 160;
/// The width of `LATENCY GRAPH`.
const GRAPH_COLUMNS: usize = 80;
/// The height of `LATENCY GRAPH`'s curve.
const GRAPH_ROWS: usize = 4;

/// The latency, in milliseconds, of an event at a time.
#[derive(Clone, Copy, Default)]
struct Sample {
    /// Unix time, in seconds, or 0 for a slot not yet used.
    time: i64,
    latency: u64,
}

/// The latest samples of an event class, in a ring.
struct Series {
    /// Where the next sample goes.
    next: usize,
    /// The highest latency since the class was reset.
    max: u64,
    samples: [Sample; SAMPLES],
}

impl Series {
    fn new() -> Self {
        Series {
            next: 0,
            max: 0,
            samples: [Sample::default(); SAMPLES],
        }
    }

    /// As Redis' `latencyAddSample`: a sample in the same second as the
    /// one before it only raises that one.
    fn add(&mut self, latency: u64, now: i64) {
        self.max = self.max.max(latency);
        let prev = &mut self.samples[(self.next + SAMPLES - 1) % SAMPLES];
        if prev.time == now {
            prev.latency = prev.latency.max(latency);
            return;
        }
        self.samples[self.next] = Sample { time: now, latency };
        self.next = (self.next + 1) % SAMPLES;
    }

    fn last(&self) -> Sample {
        self.samples[(self.next + SAMPLES - 1) % SAMPLES]
    }

    /// The samples, oldest first.
    fn history(&self) -> impl Iterator<Item = Sample> + '_ {
        (0..SAMPLES)
            .map(|j| self.samples[(self.next + j) % SAMPLES])
            .filter(|sample| sample.time != 0)
    }
}

/// Matches Redis' HDR histogram of two significant digits.
struct Histogram {
    /// All [`SLOTS`] from the start, as in Redis: growing them would slow down
    /// the calls that are already the slowest.
    slots: Vec<u64>,
    total: u64,
}

/// 256 for the first bucket, then 128 for each up to [`HISTOGRAM_MAX`]'s.
const SLOTS: usize = 3072;

impl Default for Histogram {
    fn default() -> Self {
        Self {
            slots: vec![0; SLOTS],
            total: 0,
        }
    }
}

/// In nanoseconds: Redis' `LATENCY_HISTOGRAM_MIN_VALUE` and
/// `LATENCY_HISTOGRAM_MAX_VALUE`.
const HISTOGRAM_MIN: u64 = 1;
const HISTOGRAM_MAX: u64 = 1_000_000_000;

impl Histogram {
    /// The index of the power-of-two bucket that holds `value`: with two
    /// significant digits a bucket has 256 slots, of which those after the
    /// first bucket use the upper half.
    fn bucket(value: u64) -> u32 {
        64 - (value | 255).leading_zeros() - 8
    }

    fn slot(value: u64) -> usize {
        let bucket = Self::bucket(value);
        usize::try_from(u64::from(bucket) * 128 + (value >> bucket)).unwrap_or(usize::MAX)
    }

    /// The lowest value counted as `value`.
    fn lowest_equivalent(value: u64) -> u64 {
        let bucket = Self::bucket(value);
        (value >> bucket) << bucket
    }

    /// The highest value counted as `value`.
    fn highest_equivalent(value: u64) -> u64 {
        Self::lowest_equivalent(value) + (1 << Self::bucket(value)) - 1
    }

    fn record(&mut self, nanos: u64) {
        let slot = Self::slot(nanos.clamp(HISTOGRAM_MIN, HISTOGRAM_MAX));
        self.slots[slot] += 1;
        self.total += 1;
    }

    /// As Redis' `fillCommandCDF`: the calls, and how many took at most
    /// each power of two from 1024 nanoseconds, in microseconds, where that
    /// count grows.
    fn reply(&self) -> Value {
        // The values past the last level, which the histogram's last
        // bucket ends, as Redis' iterator reports them.
        const LAST: u64 = (256 << 22) - 1;
        let mut cdf = Vec::new();
        let mut previous = 0;
        let mut level: u64 = 1024;
        while previous < self.total {
            let (highest, count) = if level <= HISTOGRAM_MAX {
                let count = self.slots.iter().take(Self::slot(level) + 1).sum();
                (Self::highest_equivalent(level), count)
            } else {
                (LAST, self.total)
            };
            if count > previous {
                cdf.push(integer(highest / 1000));
                cdf.push(integer(count));
            }
            previous = count;
            level *= 2;
        }
        Value::Map(vec![
            Value::Bulk("calls".to_owned()),
            integer(self.total),
            Value::Bulk("histogram_usec".to_owned()),
            Value::Map(cdf),
        ])
    }
}

fn integer(n: u64) -> Value {
    Value::Integer(i64::try_from(n).unwrap_or(i64::MAX))
}

pub struct Latency {
    /// `latency-monitor-threshold`, in milliseconds, or 0 for off.
    threshold: Cell<i64>,
    /// `latency-tracking`, whether the histograms are kept.
    tracking: Cell<bool>,
    /// The event classes, in the order they were first seen.
    events: RefCell<Vec<(&'static str, Series)>>,
    /// By the command's full name.
    histograms: RefCell<ByName<Histogram>>,
}

impl Default for Latency {
    /// Redis' defaults.
    fn default() -> Self {
        Latency {
            threshold: Cell::new(0),
            tracking: Cell::new(true),
            events: RefCell::default(),
            histograms: RefCell::default(),
        }
    }
}

impl Latency {
    pub fn threshold(&self) -> i64 {
        self.threshold.get()
    }

    pub fn set_threshold(&self, ms: i64) {
        self.threshold.set(ms);
    }

    pub fn tracking(&self) -> bool {
        self.tracking.get()
    }

    pub fn set_tracking(&self, on: bool) {
        self.tracking.set(on);
    }

    pub fn is_slow(&self, latency: Duration) -> bool {
        let threshold = self.threshold.get();
        threshold != 0 && latency.as_millis() >= u128::from(threshold.unsigned_abs())
    }

    /// Note that `event` took `latency`, if that is at least the threshold,
    /// as Redis' `latencyAddSampleIfNeeded`.
    pub fn add_sample_if_needed(&self, event: &'static str, latency: Duration) {
        if !self.is_slow(latency) {
            return;
        }
        let ms = u64::try_from(latency.as_millis()).unwrap_or(u64::MAX);
        let now = slowlog::unix_time();
        let mut events = self.events.borrow_mut();
        if let Some((_, series)) = events.iter_mut().find(|(name, _)| *name == event) {
            series.add(ms, now);
        } else {
            let mut series = Series::new();
            series.add(ms, now);
            events.push((event, series));
        }
    }

    /// Drop every command's histogram, as `CONFIG RESETSTAT` does.
    pub fn reset_histograms(&self) {
        self.histograms.take();
    }

    /// Add a call of the command named `name` to its histogram, if
    /// `latency-tracking` is on.
    pub fn record_call(&self, name: &'static str, duration: Duration) {
        if !self.tracking.get() {
            return;
        }
        let nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        self.histograms.borrow_mut().entry(name).record(nanos);
    }

    // LATENCY DOCTOR | GRAPH event | HISTOGRAM [command ...] | HISTORY event
    //     | LATEST | RESET [event ...] | HELP
    /// The arity of each subcommand is already checked.
    pub(crate) fn handle(&self, args: &[Bytes], slowlog: &SlowLog) -> Result<Value> {
        let subcommand = args.bulk(0)?.to_ascii_lowercase();
        let rest = &args[1..];
        Ok(match subcommand.as_str() {
            "doctor" => Value::Verbatim(self.report(slowlog).into_bytes()),
            "graph" => {
                let event = &rest[0];
                let events = self.events.borrow();
                let Some((name, series)) = events.iter().find(|(name, _)| name.as_bytes() == event)
                else {
                    bail!(
                        "ERR No samples available for event '{}'",
                        settings::one_line(event)
                    );
                };
                Value::Verbatim(graph(name, series).into_bytes())
            }
            "histogram" => self.histogram(rest),
            "history" => {
                let events = self.events.borrow();
                let series = events.iter().find(|(name, _)| name.as_bytes() == rest[0]);
                Value::Array(
                    series
                        .into_iter()
                        .flat_map(|(_, series)| series.history())
                        .map(|sample| {
                            Value::Array(vec![Value::Integer(sample.time), integer(sample.latency)])
                        })
                        .collect(),
                )
            }
            "latest" => Value::Array(
                self.events
                    .borrow()
                    .iter()
                    .map(|(name, series)| {
                        let last = series.last();
                        Value::Array(vec![
                            Value::Bulk((*name).to_owned()),
                            Value::Integer(last.time),
                            integer(last.latency),
                            integer(series.max),
                        ])
                    })
                    .collect(),
            ),
            "reset" => {
                let mut events = self.events.borrow_mut();
                let before = events.len();
                if rest.is_empty() {
                    events.clear();
                } else {
                    events.retain(|(name, _)| {
                        !rest
                            .iter()
                            .any(|event| name.as_bytes().eq_ignore_ascii_case(event))
                    });
                }
                Value::Integer(i64::try_from(before - events.len())?)
            }
            _ => settings::help_reply(
                "LATENCY",
                &[
                    "DOCTOR",
                    "    Return a human readable latency analysis report.",
                    "GRAPH <event>",
                    "    Return an ASCII latency graph for the <event> class.",
                    "HISTORY <event>",
                    "    Return time-latency samples for the <event> class.",
                    "LATEST",
                    "    Return the latest latency samples for all events.",
                    "RESET [<event> ...]",
                    "    Reset latency data of one or more <event> classes.",
                    "    (default: reset all data for all event classes)",
                    "HISTOGRAM [COMMAND ...]",
                    "    Return a cumulative distribution of latencies in the format of a histogram for the specified command names.",
                    "    If no commands are specified then all histograms are replied.",
                ],
            ),
        })
    }

    /// As Redis' `latencyAllCommandsFillCDF` and
    /// `latencySpecificCommandsFillCDF`: each command named, or every one,
    /// then its subcommands, if it was called. Unknown names are skipped.
    fn histogram(&self, names: &[Bytes]) -> Value {
        let specs: Vec<&'static CommandSpec> = if names.is_empty() {
            Command::VARIANTS
                .iter()
                .map(|command| command.spec())
                .collect()
        } else {
            names
                .iter()
                .filter_map(|name| commands::lookup(name))
                .collect()
        };
        let histograms = self.histograms.borrow();
        let mut reply = Vec::new();
        for spec in specs {
            for spec in std::iter::once(spec).chain(spec.implemented_subcommands()) {
                if let Some(histogram) = histograms.get(spec.name) {
                    reply.push(Value::Bulk(spec.name.to_owned()));
                    reply.push(histogram.reply());
                }
            }
        }
        Value::Map(reply)
    }

    /// As Redis' `createLatencyReport`, for the events this server notes.
    fn report(&self, slowlog: &SlowLog) -> String {
        let events = self.events.borrow();
        let threshold = self.threshold.get();
        if events.is_empty() && threshold == 0 {
            return "I'm sorry, Dave, I can't do that. Latency monitoring is disabled in this Redis instance. You may use \"CONFIG SET latency-monitor-threshold <milliseconds>.\" in order to enable it. If we weren't in a deep space mission I'd suggest to take a look at https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency-monitor.\n".to_owned();
        }
        let mut report = String::new();
        let mut advices = 0;
        let mut slowlog_enabled = false;
        let mut slowlog_tuning = false;
        let mut slowlog_inspect = false;
        let mut scheduler = false;
        let mut large_objects = false;
        let now = slowlog::unix_time();
        for (n, (name, series)) in events.iter().enumerate() {
            if n == 0 {
                report.push_str("Dave, I have observed latency spikes in this Redis instance. You don't mind talking about it, do you Dave?\n\n");
            }
            let stats = Stats::of(series, now);
            #[allow(clippy::cast_precision_loss)] // As Redis divides them.
            let period = stats.period as f64 / stats.samples as f64;
            let _ = write!(
                report,
                "{}. {name}: {} latency spikes (average {}ms, mean deviation {}ms, period {period:.2} sec). Worst all time event {}ms.",
                n + 1,
                stats.samples,
                stats.avg,
                stats.mad,
                series.max,
            );
            if name.eq_ignore_ascii_case("command") {
                if slowlog.log_slower_than() < 0 || slowlog.max_len() == 0 {
                    slowlog_enabled = true;
                    advices += 1;
                } else if slowlog.log_slower_than() / 1000 > threshold {
                    slowlog_tuning = true;
                    advices += 1;
                }
                slowlog_inspect = true;
                large_objects = true;
                advices += 2;
            }
            if name.eq_ignore_ascii_case("fast-command") {
                scheduler = true;
                advices += 1;
            }
            report.push('\n');
        }
        let disable_thp = anon_huge_pages() > 0;
        if disable_thp {
            advices += 1;
        }
        if events.is_empty() && advices == 0 {
            report.push_str("Dave, no latency spike was observed during the lifetime of this Redis instance, not in the slightest bit. I honestly think you ought to sit down calmly, take a stress pill, and think things over.\n");
        } else if !events.is_empty() && advices == 0 {
            report.push_str("\nWhile there are latency events logged, I'm not able to suggest any easy fix. Please use the Redis community to get some help, providing this report in your help request.\n");
        } else {
            report.push_str("\nI have a few advices for you:\n\n");
            let suggested = threshold.saturating_mul(1000);
            if slowlog_enabled {
                let _ = writeln!(report, "- There are latency issues with potentially slow commands you are using. Try to enable the Slow Log Redis feature using the command 'CONFIG SET slowlog-log-slower-than {suggested}'. If the Slow log is disabled Redis is not able to log slow commands execution for you.");
            }
            if slowlog_tuning {
                let _ = writeln!(report, "- Your current Slow Log configuration only logs events that are slower than your configured latency monitor threshold. Please use 'CONFIG SET slowlog-log-slower-than {suggested}'.");
            }
            if slowlog_inspect {
                report.push_str("- Check your Slow Log to understand what are the commands you are running which are too slow to execute. Please check https://redis.io/commands/slowlog for more information.\n");
            }
            if scheduler {
                report.push_str(concat!(
                    "- The system is slow to execute Redis code paths not containing system calls. This usually means the system does not provide Redis CPU time to run for long periods. You should try to:\n",
                    "  1) Lower the system load.\n",
                    "  2) Use a computer / VM just for Redis if you are running other software in the same system.\n",
                    "  3) Check if you have a \"noisy neighbour\" problem.\n",
                    "  4) Check with 'redis-cli --intrinsic-latency 100' what is the intrinsic latency in your system.\n",
                    "  5) Check if the problem is allocator-related by recompiling Redis with MALLOC=libc, if you are using Jemalloc. However this may create fragmentation problems.\n",
                ));
            }
            if large_objects {
                report.push_str("- Deleting, expiring or evicting (because of maxmemory policy) large objects is a blocking operation. If you have very large objects that are often deleted, expired, or evicted, try to fragment those objects into multiple smaller objects.\n");
            }
            if disable_thp {
                report.push_str("- I detected a non zero amount of anonymous huge pages used by your process. This creates very serious latency events in different conditions, especially when Redis is persisting on disk. To disable THP support use the command 'echo never > /sys/kernel/mm/transparent_hugepage/enabled', make sure to also add it into /etc/rc.local so that the command will be executed again after a reboot. Note that even if you have already disabled THP, you still need to restart the Redis process to get rid of the huge pages already created.\n");
            }
        }
        report
    }
}

/// An event class's samples summed up, as Redis' `analyzeLatencyForEvent`.
struct Stats {
    samples: u64,
    avg: u64,
    /// The mean absolute deviation from `avg`.
    mad: u64,
    /// The seconds since the oldest sample, at least 1.
    period: i64,
}

impl Stats {
    fn of(series: &Series, now: i64) -> Self {
        let history: Vec<Sample> = series.history().collect();
        let samples = history.len() as u64;
        let sum: u64 = history.iter().map(|s| s.latency).sum();
        let avg = sum / samples.max(1);
        let oldest = history.iter().map(|s| s.time).min().unwrap_or(now);
        let period = (now - oldest).max(1);
        let deviation: u64 = history.iter().map(|s| s.latency.abs_diff(avg)).sum();
        Stats {
            samples,
            avg,
            mad: deviation / samples.max(1),
            period,
        }
    }
}

/// The bytes of transparent huge pages the process uses, as Redis'
/// `THPGetAnonHugePagesSize`, or 0 if that cannot be read.
fn anon_huge_pages() -> u64 {
    let Ok(smaps) = std::fs::read_to_string("/proc/self/smaps") else {
        return 0;
    };
    smaps
        .lines()
        .filter_map(|line| line.strip_prefix("AnonHugePages:"))
        .filter_map(|rest| {
            rest.trim()
                .trim_end_matches("kB")
                .trim()
                .parse::<u64>()
                .ok()
        })
        .sum::<u64>()
        * 1024
}

/// As Redis' `latencyCommandGenSparkeline`: a heading, then the samples
/// drawn as a filled sparkline, each labelled with how long ago it was.
fn graph(event: &str, series: &Series) -> String {
    let now = slowlog::unix_time();
    let samples: Vec<Sample> = series.history().collect();
    let min = samples.iter().map(|s| s.latency).min().unwrap_or(0);
    let max = samples.iter().map(|s| s.latency).max().unwrap_or(0);
    let labels: Vec<String> = samples
        .iter()
        .map(|sample| {
            let elapsed = now - sample.time;
            match elapsed {
                ..60 => format!("{elapsed}s"),
                60..3600 => format!("{}m", elapsed / 60),
                3600..86_400 => format!("{}h", elapsed / 3600),
                _ => format!("{}d", elapsed / 86_400),
            }
        })
        .collect();
    let mut graph = format!(
        "{event} - high {max} ms, low {min} ms (all time high {} ms)\n{}\n",
        series.max,
        "-".repeat(GRAPH_COLUMNS)
    );
    let values: Vec<u64> = samples.iter().map(|s| s.latency).collect();
    for (j, start) in (0..values.len()).step_by(GRAPH_COLUMNS).enumerate() {
        if j != 0 {
            graph.push('\n');
        }
        let end = (start + GRAPH_COLUMNS).min(values.len());
        sparkline(
            &mut graph,
            &values[start..end],
            &labels[start..end],
            min,
            max,
        );
    }
    graph
}

/// As Redis' `sparklineRenderRange` with `SPARKLINE_FILL`: the curve over
/// `GRAPH_ROWS` rows, then, after a blank row, the labels read downwards.
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)] // As Redis computes the steps, in doubles truncated to ints.
fn sparkline(out: &mut String, values: &[u64], labels: &[String], min: u64, max: u64) {
    const FILL: &[u8] = b"_o#";
    let charset_len = FILL.len();
    let steps = charset_len * GRAPH_ROWS;
    let relmax = if max == min { 1.0 } else { (max - min) as f64 };
    let step_of = |value: u64| {
        let relval = (value - min) as f64;
        let step = f64::from((relval * steps as f64) as i32) / relmax;
        (step as usize).min(steps - 1)
    };
    for row in 0..GRAPH_ROWS {
        let line: String = values
            .iter()
            .map(|&value| {
                let step = step_of(value);
                let lower = (GRAPH_ROWS - row - 1) * charset_len;
                match step.checked_sub(lower) {
                    Some(i) if i < charset_len => FILL[i] as char,
                    Some(_) => '|',
                    None => ' ',
                }
            })
            .collect();
        out.push_str(&line);
        out.push('\n');
    }
    // A blank row, then one for each character of the longest label.
    out.push_str(&" ".repeat(values.len()));
    out.push('\n');
    let longest = labels.iter().map(String::len).max().unwrap_or(0);
    for i in 0..longest {
        let line: String = labels
            .iter()
            .map(|label| label.as_bytes().get(i).map_or(' ', |&b| b as char))
            .collect();
        out.push_str(&line);
        out.push('\n');
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_slots_end_with_the_slowest_call_a_histogram_tells_apart() {
        let slowest = Histogram::bucket(HISTOGRAM_MAX);
        let last = Histogram::slot((256 << slowest) - 1);
        assert_eq!(last, SLOTS - 1);
        Histogram::default().record(u64::MAX);
    }

    #[test]
    fn a_sample_in_the_same_second_raises_the_one_before() {
        let mut series = Series::new();
        series.add(5, 100);
        series.add(3, 100);
        series.add(9, 100);
        series.add(2, 101);
        let history: Vec<(i64, u64)> = series.history().map(|s| (s.time, s.latency)).collect();
        assert_eq!(history, [(100, 9), (101, 2)]);
        assert_eq!(series.max, 9);
    }

    #[test]
    fn the_series_keeps_its_latest_samples() {
        let mut series = Series::new();
        for t in 1..=200_i64 {
            series.add(t.unsigned_abs(), t);
        }
        let history: Vec<i64> = series.history().map(|s| s.time).collect();
        assert_eq!(history.len(), SAMPLES);
        assert_eq!((history[0], history[SAMPLES - 1]), (41, 200));
        assert_eq!(series.last().time, 200);
    }

    #[test]
    fn each_slot_counts_the_values_equivalent_to_its_lowest() {
        let mut last = 0;
        let mut value = HISTOGRAM_MIN;
        while value <= HISTOGRAM_MAX {
            assert_eq!(value, Histogram::lowest_equivalent(value));
            let slot = Histogram::slot(value);
            assert_eq!(slot, last + 1);
            let highest = Histogram::highest_equivalent(value);
            assert_eq!(slot, Histogram::slot(highest));
            (last, value) = (slot, highest + 1);
        }
        assert!(last < 3072);
    }

    #[test]
    fn the_histogram_buckets_as_redis_hdr_histogram_does() {
        assert_eq!(Histogram::lowest_equivalent(255), 255);
        assert_eq!(Histogram::lowest_equivalent(257), 256);
        assert_eq!(Histogram::lowest_equivalent(1031), 1024);
        assert_eq!(Histogram::highest_equivalent(1024), 1031);
        let mut histogram = Histogram::default();
        for nanos in [100, 1500, 1500, 3_000_000, 2_000_000_000] {
            histogram.record(nanos);
        }
        let Value::Map(reply) = histogram.reply() else {
            panic!()
        };
        let Value::Map(cdf) = &reply[3] else { panic!() };
        let cdf: Vec<i64> = cdf
            .iter()
            .map(|v| match v {
                Value::Integer(n) => *n,
                _ => panic!(),
            })
            .collect();
        // 1024 ns holds the first, 2048 the next two, 2^22 the next, and
        // the last bucket the one clamped to a second.
        assert_eq!(cdf, [1, 1, 2, 3, 4227, 4, 1_073_741, 5]);
    }

    #[test]
    fn the_graph_draws_as_redis_draws_it() {
        let values = [1, 5, 10];
        let labels = ["3s", "12s", "1m"].map(str::to_owned);
        let mut out = String::new();
        sparkline(&mut out, &values, &labels, 1, 10);
        assert_eq!(out, "  #\n  |\n #|\n_||\n   \n311\ns2m\n s \n");
    }
}
