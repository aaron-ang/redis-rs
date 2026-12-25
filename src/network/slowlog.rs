//! The slow log, as Redis' `slowlog.c`: the latest commands that took at
//! least `slowlog-log-slower-than` microseconds to run, newest first.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::clock::Ticks;
use crate::data;
use crate::network::resp::Value;

use super::args::Args;
use super::settings;

/// Commands shorter than this are not measured for CPU time, as in Redis,
/// whose estimate could not tell their time off the CPU from none.
const CPU_MIN_MEASURED: Duration = Duration::from_millis(10);

/// How old a checkpoint may be for a batch to share it. Reading the CPU time
/// is a system call, slower than a short batch. A measured time is too high
/// by at most this, a tenth of the shortest command measured.
const CHECKPOINT_MAX_AGE: Duration = Duration::from_millis(1);

/// A logged command.
struct Entry {
    id: i64,
    /// Unix time, in seconds, when it was logged.
    time: i64,
    /// How long it ran, in microseconds.
    duration: i64,
    /// Its name and arguments, trimmed as Redis trims them.
    words: Vec<Bytes>,
    peer: String,
    client_name: String,
    /// How many words it had before they were trimmed.
    argc: i64,
    /// An upper bound of the CPU time it took, in microseconds, or 0 if
    /// that was not measured.
    cpu: i64,
}

/// A checkpoint of the command thread's CPU time, from which a slow
/// command's CPU time is estimated, as Redis' `server.cpu_checkpoint`.
#[derive(Clone, Copy)]
struct CpuSample {
    wall: Ticks,
    cpu: Duration,
}

impl CpuSample {
    fn now() -> Option<Self> {
        thread_cpu_time().map(|cpu| Self {
            wall: Ticks::now(),
            cpu,
        })
    }
}

/// A command about to be logged, if it was slow enough.
pub(crate) struct Logged<'a> {
    /// Its name and arguments, as given.
    pub words: &'a [&'a [u8]],
    /// The indexes in `words` hidden as `(redacted)`, in ascending order.
    pub redacted: &'a [usize],
    pub peer: &'a str,
    pub client_name: Option<String>,
    /// How long it ran, not counting time spent blocked.
    pub duration: Duration,
    /// Whether it ran in one go, so its CPU time can be estimated.
    pub measurable: bool,
}

pub struct SlowLog {
    entries: RefCell<VecDeque<Entry>>,
    next_id: Cell<i64>,
    log_slower_than: Cell<i64>,
    max_len: Cell<i64>,
    max_argc: Cell<i64>,
    max_string_len: Cell<i64>,
    off_cpu_tracking: Cell<bool>,
    checkpoint: Cell<Option<CpuSample>>,
}

impl Default for SlowLog {
    /// Redis' defaults.
    fn default() -> Self {
        SlowLog {
            entries: RefCell::default(),
            next_id: Cell::new(0),
            log_slower_than: Cell::new(10_000),
            max_len: Cell::new(128),
            max_argc: Cell::new(32),
            max_string_len: Cell::new(128),
            off_cpu_tracking: Cell::new(true),
            checkpoint: Cell::new(None),
        }
    }
}

impl SlowLog {
    pub fn log_slower_than(&self) -> i64 {
        self.log_slower_than.get()
    }

    pub fn set_log_slower_than(&self, us: i64) {
        let was_on = self.log_slower_than.replace(us) >= 0;
        if was_on != (us >= 0) {
            // Checkpoints are only taken while logging is on.
            self.checkpoint();
        }
    }

    pub fn max_len(&self) -> i64 {
        self.max_len.get()
    }

    /// As in Redis, a log longer than this is trimmed when the next
    /// command is logged.
    pub fn set_max_len(&self, len: i64) {
        self.max_len.set(len);
    }

    pub fn max_argc(&self) -> i64 {
        self.max_argc.get()
    }

    pub fn set_max_argc(&self, argc: i64) {
        self.max_argc.set(argc);
    }

    pub fn max_string_len(&self) -> i64 {
        self.max_string_len.get()
    }

    pub fn set_max_string_len(&self, len: i64) {
        self.max_string_len.set(len);
    }

    pub fn off_cpu_tracking(&self) -> bool {
        self.off_cpu_tracking.get()
    }

    pub fn set_off_cpu_tracking(&self, on: bool) {
        if self.off_cpu_tracking.replace(on) != on {
            // A checkpoint from before it was off would cover time it did
            // not track.
            self.checkpoint();
        }
    }

    /// Whether a command that ran this long is logged, as Redis'
    /// `slowlogWouldLog`.
    pub fn would_log(&self, duration: Duration) -> bool {
        let threshold = self.log_slower_than.get();
        threshold >= 0 && self.max_len.get() > 0 && micros(duration) >= threshold
    }

    /// Checkpoint at most once per [`CHECKPOINT_MAX_AGE`]. Redis does so once
    /// per event loop cycle, which may run many clients' batches.
    pub fn start_batch(&self) {
        let recent = self
            .checkpoint
            .get()
            .is_some_and(|sample| sample.wall.elapsed() < CHECKPOINT_MAX_AGE);
        if !recent {
            self.checkpoint();
        }
    }

    /// Lets a slow command be measured without a system call for every command.
    fn checkpoint(&self) {
        let tracks = self.off_cpu_tracking.get() && self.log_slower_than.get() >= 0;
        self.checkpoint.set(tracks.then(CpuSample::now).flatten());
    }

    /// Log `command` if it was slow enough, as Redis'
    /// `slowlogPushCurrentCommand`.
    pub(crate) fn push(&self, command: &Logged) {
        if !self.would_log(command.duration) {
            return;
        }
        let cpu = if command.measurable {
            self.cpu_estimate(command.duration)
        } else {
            0
        };
        let entry = Entry {
            id: self.next_id.replace(self.next_id.get() + 1),
            time: unix_time(),
            duration: micros(command.duration),
            words: self.trim(command.words, command.redacted),
            peer: command.peer.to_owned(),
            client_name: command.client_name.clone().unwrap_or_default(),
            argc: i64::try_from(command.words.len()).unwrap_or(i64::MAX),
            cpu,
        };
        let mut entries = self.entries.borrow_mut();
        entries.push_front(entry);
        let max = usize::try_from(self.max_len.get()).unwrap_or(usize::MAX);
        entries.truncate(max);
    }

    /// As Redis' `slowlogMeasureCpu` on its main thread: at most the CPU
    /// time the thread took since the checkpoint, and at most `duration`,
    /// less the time the thread was surely off the CPU. The checkpoint then
    /// moves to now, as in Redis.
    fn cpu_estimate(&self, duration: Duration) -> i64 {
        if !self.off_cpu_tracking.get() || duration < CPU_MIN_MEASURED {
            return 0;
        }
        let Some(start) = self.checkpoint.get() else {
            return 0;
        };
        let Some(now) = CpuSample::now() else {
            return 0;
        };
        self.checkpoint.set(Some(now));
        let measured = micros(duration);
        let window = micros(now.wall.since(start.wall));
        let window_cpu = micros(now.cpu.saturating_sub(start.cpu));
        let gap = (window - window_cpu).max(0);
        let cpu = window_cpu.min(measured);
        let off_max = gap.min(measured);
        let off_min = (measured - cpu).min(off_max);
        measured - off_min
    }

    /// `words` as Redis' `slowlogCreateEntry` keeps them: at most
    /// `slowlog-entry-max-argc`, the last of those then counting the rest,
    /// and each at most `slowlog-entry-max-string-len` bytes long, a
    /// redacted one too, as Redis has replaced it by then.
    fn trim(&self, words: &[&[u8]], redacted: &[usize]) -> Vec<Bytes> {
        let max_argc = usize::try_from(self.max_argc.get()).unwrap_or(usize::MAX);
        let max_len = usize::try_from(self.max_string_len.get()).unwrap_or(usize::MAX);
        let kept = words.len().min(max_argc);
        let mut hidden = redacted.iter().peekable();
        let mut trimmed = Vec::with_capacity(kept);
        for (i, &word) in words.iter().enumerate().take(kept) {
            let word = if hidden.next_if_eq(&&i).is_some() {
                b"(redacted)"
            } else {
                word
            };
            if kept != words.len() && i == kept - 1 {
                let more = words.len() - kept + 1;
                trimmed.push(Bytes::from(format!("... ({more} more arguments)")));
            } else if word.len() > max_len {
                let mut long = word[..max_len].to_vec();
                long.extend_from_slice(
                    format!("... ({} more bytes)", word.len() - max_len).as_bytes(),
                );
                trimmed.push(Bytes::from(long));
            } else {
                trimmed.push(Bytes::copy_from_slice(word));
            }
        }
        trimmed
    }

    // SLOWLOG GET [count] | SLOWLOG LEN | SLOWLOG RESET | SLOWLOG HELP
    pub(crate) fn handle(&self, args: &[Bytes]) -> Result<Value> {
        let subcommand = args.bulk(0)?.to_ascii_lowercase();
        Ok(match subcommand.as_str() {
            // As Redis' `addReplySubcommandSyntaxError`: its arity lets
            // `GET` take any number of arguments, but it takes one.
            "get" if args.len() > 2 => bail!(
                "ERR unknown subcommand or wrong number of arguments for '{}'. Try SLOWLOG HELP.",
                settings::one_line(&args[0])
            ),
            "get" => {
                let len = self.entries.borrow().len();
                let count = match args.get(1) {
                    None => 10,
                    Some(count) => {
                        match std::str::from_utf8(count).ok().and_then(data::string2ll) {
                            Some(-1) => len,
                            Some(count) if count >= 0 => {
                                usize::try_from(count).unwrap_or(usize::MAX)
                            }
                            _ => bail!("ERR count should be greater than or equal to -1"),
                        }
                    }
                };
                Value::Array(
                    self.entries
                        .borrow()
                        .iter()
                        .take(count)
                        .map(Entry::reply)
                        .collect(),
                )
            }
            "len" => Value::Integer(i64::try_from(self.entries.borrow().len()).unwrap_or(i64::MAX)),
            "reset" => {
                self.entries.borrow_mut().clear();
                Value::String("OK".to_owned())
            }
            _ => settings::help_reply(
                "SLOWLOG",
                &[
                    "GET [<count>]",
                    "    Return top <count> entries from the slowlog (default: 10, -1 mean all).",
                    "    Entries are made of:",
                    "    id, timestamp, time in microseconds, arguments array, client IP and port,",
                    "    client name, total argument count, upper-bound estimate of CPU time in",
                    "    microseconds",
                    "    (0 when not measured: blocked, shorter than 10 milliseconds, or",
                    "    off-cpu-tracking is off)",
                    "LEN",
                    "    Return the length of the slowlog.",
                    "RESET",
                    "    Reset the slowlog.",
                ],
            ),
        })
    }
}

impl Entry {
    fn reply(&self) -> Value {
        Value::Array(vec![
            Value::Integer(self.id),
            Value::Integer(self.time),
            Value::Integer(self.duration),
            Value::Array(
                self.words
                    .iter()
                    .map(|word| Value::BufBulk(word.to_vec()))
                    .collect(),
            ),
            Value::Bulk(self.peer.clone()),
            Value::Bulk(self.client_name.clone()),
            Value::Integer(self.argc),
            Value::Integer(self.cpu),
        ])
    }
}

/// `duration` in whole microseconds.
pub(crate) fn micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

/// The Unix time, in seconds.
pub(crate) fn unix_time() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
}

/// The CPU time the calling thread has taken, user and system.
fn thread_cpu_time() -> Option<Duration> {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `clock_gettime` only writes to the `timespec` it is given,
    // which lives for the call.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &raw mut time) };
    if status != 0 {
        return None;
    }
    Some(Duration::new(
        u64::try_from(time.tv_sec).ok()?,
        u32::try_from(time.tv_nsec).ok()?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn logged<'a>(words: &'a [&'a [u8]], redacted: &'a [usize]) -> Logged<'a> {
        Logged {
            words,
            redacted,
            peer: "127.0.0.1:5000",
            client_name: Some("me".to_owned()),
            duration: Duration::from_micros(20),
            measurable: true,
        }
    }

    fn words(log: &SlowLog) -> Vec<Vec<Bytes>> {
        log.entries
            .borrow()
            .iter()
            .map(|e| e.words.clone())
            .collect()
    }

    #[test]
    fn only_commands_as_slow_as_the_threshold_are_logged() {
        let log = SlowLog::default();
        log.set_log_slower_than(20);
        log.push(&logged(&[b"GET", b"k"], &[]));
        log.set_log_slower_than(21);
        log.push(&logged(&[b"GET", b"k"], &[]));
        log.set_log_slower_than(-1);
        log.push(&logged(&[b"GET", b"k"], &[]));
        assert_eq!(log.entries.borrow().len(), 1);
        let entry = &log.entries.borrow()[0];
        assert_eq!((entry.id, entry.duration, entry.argc), (0, 20, 2));
        // Too short for its CPU time to be measured.
        assert_eq!(entry.cpu, 0);
        assert_eq!(entry.client_name, "me");
    }

    #[test]
    fn the_log_keeps_the_newest_up_to_its_length() {
        let log = SlowLog::default();
        log.set_log_slower_than(0);
        for key in [b"a", b"b", b"c"] {
            log.push(&logged(&[b"GET", key], &[]));
        }
        log.set_max_len(2);
        // Trimmed only as the next command is logged.
        assert_eq!(log.entries.borrow().len(), 3);
        log.push(&logged(&[b"GET", b"d"], &[]));
        let ids: Vec<i64> = log.entries.borrow().iter().map(|e| e.id).collect();
        assert_eq!(ids, [3, 2]);
        log.set_max_len(0);
        log.push(&logged(&[b"GET", b"e"], &[]));
        assert_eq!(log.entries.borrow().len(), 2);
    }

    #[test]
    fn long_commands_are_trimmed_as_redis_trims_them() {
        let log = SlowLog::default();
        log.set_log_slower_than(0);
        log.set_max_argc(3);
        log.set_max_string_len(4);
        log.push(&logged(&[b"SET", b"key", b"value", b"EX", b"10"], &[]));
        log.push(&logged(&[b"AUTH", b"password"], &[1]));
        log.push(&logged(&[b"GET", b"abcde"], &[]));
        assert_eq!(
            words(&log),
            [
                vec![Bytes::from("GET"), Bytes::from("abcd... (1 more bytes)")],
                vec![Bytes::from("AUTH"), Bytes::from("(red... (6 more bytes)")],
                vec![
                    Bytes::from("SET"),
                    Bytes::from("key"),
                    Bytes::from("... (3 more arguments)")
                ],
            ]
        );
    }

    #[test]
    fn a_long_command_is_measured_for_cpu_time_from_the_checkpoint() {
        let log = SlowLog::default();
        log.set_log_slower_than(0);
        log.checkpoint();
        let mut command = logged(&[b"DEBUG"], &[]);
        command.duration = Duration::from_millis(50);
        log.push(&command);
        let cpu = log.entries.borrow()[0].cpu;
        // At most the command's time, and more than none, as the thread
        // ran meanwhile.
        assert!((1..=50_000).contains(&cpu), "{cpu}");
        command.measurable = false;
        log.push(&command);
        assert_eq!(log.entries.borrow()[0].cpu, 0);
    }

    #[test]
    fn batches_share_a_recent_checkpoint() {
        let log = SlowLog::default();
        let taken = |log: &SlowLog| log.checkpoint.get().expect("a checkpoint").wall;
        log.start_batch();
        let first = taken(&log);
        std::thread::sleep(2 * CHECKPOINT_MAX_AGE);
        log.start_batch();
        let second = taken(&log);
        assert!(second.since(first) >= CHECKPOINT_MAX_AGE);
        // Retried, as this thread may be held up between the two.
        let shared = (0..100).any(|_| {
            log.checkpoint();
            let first = taken(&log);
            log.start_batch();
            taken(&log) == first
        });
        assert!(shared);
    }
}
