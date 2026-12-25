//! `HOTKEYS`, as Redis' `hotkeys.c`: a session that finds the keys whose
//! commands took the most time or network bytes.
//!
//! Each command with keys adds its time, or its bytes in and out, split
//! evenly between its keys, to a top-K of keys. Redis keeps the top-K in a
//! Cuckoo Heavy Keeper sketch of `10 * COUNT` keys; here it is a Space
//! Saving summary of as many keys. Both are exact while the session sees
//! no more keys than that, and both bound the memory a session takes.
//!
//! ```text
//! weights    { key -> weight, ... }       at most `capacity` keys
//!
//! add(key, w)
//!   held               weight += w
//!   not held, room     weight  = w
//!   not held, full     weight  = lightest + w, and the lightest key is dropped
//! ```
//!
//! So a held key's weight may be too high, by at most the weight it took over, but
//! never too low. Any key with more than `total / capacity` of the weight is held.

use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    hash::{BuildHasher, Hasher},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::data;
use crate::network::resp::Value;

/// The last slot, as Redis reports the slots of a server outside cluster
/// mode.
const LAST_SLOT: i64 = 16383;

/// The metrics a session may track.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
struct Metrics {
    cpu: bool,
    net: bool,
}

/// What a command adds to the session: its run time, its bytes in and
/// out, or both, as Redis' `hotkeyMetrics`.
#[derive(Clone, Copy, Default, Debug)]
pub struct Usage {
    pub cpu_us: u64,
    pub net_bytes: u64,
}

/// The heaviest keys seen, as a Space Saving summary of `capacity` keys:
/// a key not held takes the place of the lightest one, starting from its
/// weight.
#[derive(Debug)]
struct TopK {
    capacity: usize,
    weights: HashMap<Bytes, u64>,
    /// Every weight added, as Redis' `chkTopK.total`.
    total: u64,
}

impl TopK {
    fn new(capacity: usize) -> Self {
        TopK {
            capacity,
            weights: HashMap::new(),
            total: 0,
        }
    }

    fn add(&mut self, key: &Bytes, weight: u64) {
        // As Redis' `chkTopKUpdate`: no weight, no change, so a held key
        // is not dropped for it.
        if weight == 0 {
            return;
        }
        self.total += weight;
        if let Some(held) = self.weights.get_mut(key) {
            *held += weight;
            return;
        }
        let floor = if self.weights.len() < self.capacity {
            0
        } else {
            let Some((lightest, &floor)) = self.weights.iter().min_by_key(|(_, &w)| w) else {
                return;
            };
            let lightest = lightest.clone();
            self.weights.remove(&lightest);
            floor
        };
        // A copy: the key is a slice of the whole batch of requests read,
        // which must not stay in memory for the ranking.
        self.weights
            .insert(Bytes::copy_from_slice(key), floor + weight);
    }

    /// The `count` heaviest keys with a weight, heaviest first.
    fn top(&self, count: usize) -> Vec<(&Bytes, u64)> {
        let mut keys: Vec<_> = self
            .weights
            .iter()
            .filter(|(_, &w)| w > 0)
            .map(|(key, &w)| (key, w))
            .collect();
        keys.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        keys.truncate(count);
        keys
    }
}

/// One tracking session, from `HOTKEYS START` until `HOTKEYS RESET`.
#[derive(Debug)]
struct Session {
    /// Which session this is, so a command measured in an earlier one is
    /// not added to it.
    id: u64,
    active: bool,
    count: usize,
    /// Until it stops, how long it is to track, or zero for ever; then how
    /// long it tracked. In milliseconds.
    duration_ms: i64,
    sample_ratio: u32,
    /// When it started, in Unix milliseconds.
    start_ms: i64,
    /// The process' CPU time when it started, user then system.
    cpu_at_start: (Duration, Duration),
    cpu: Option<TopK>,
    net: Option<TopK>,
    /// The time and bytes of every command with keys, whether its keys
    /// were sampled or not.
    all_cpu_us: u64,
    all_net_bytes: u64,
}

impl Session {
    /// Stop the session if its duration has passed, as Redis' cron does.
    fn expire(&mut self, now_ms: i64) {
        let elapsed = now_ms.saturating_sub(self.start_ms);
        if self.active && self.duration_ms > 0 && elapsed >= self.duration_ms {
            self.active = false;
            self.duration_ms = elapsed;
        }
    }
}

/// The server's tracking session, if one was started.
#[derive(Default)]
pub struct HotKeys {
    session: RefCell<Option<Session>>,
    /// The ID of the last session started.
    last_id: Cell<u64>,
    /// The state of the generator that samples keys.
    random: Cell<u64>,
}

impl HotKeys {
    /// The ID of the session tracking now, if one is, so commands should
    /// be measured for it.
    #[must_use]
    pub fn tracking(&self) -> Option<u64> {
        let mut session = self.session.borrow_mut();
        let session = session.as_mut()?;
        session.expire(now_ms());
        session.active.then_some(session.id)
    }

    fn active(&self) -> bool {
        self.tracking().is_some()
    }

    /// Add what a command with `keys` used, split evenly between them, as
    /// Redis' `hotkeyStatsUpdateCurrentCmd`, if session `id`, which it was
    /// measured for, is still tracking. The keys are sampled together,
    /// with probability `1 / SAMPLE`.
    pub fn record(&self, id: u64, keys: &[Bytes], usage: Usage) {
        if keys.is_empty() || self.tracking() != Some(id) {
            return;
        }
        let sampled = {
            let session = self.session.borrow();
            match session.as_ref() {
                Some(session) => session.sample_ratio,
                None => return,
            }
        };
        let sampled = sampled <= 1 || self.next_random().is_multiple_of(u64::from(sampled));
        let mut session = self.session.borrow_mut();
        let Some(session) = session.as_mut() else {
            return;
        };
        session.all_cpu_us += usage.cpu_us;
        session.all_net_bytes += usage.net_bytes;
        if !sampled {
            return;
        }
        let n = keys.len() as u64;
        for key in keys {
            if let Some(cpu) = &mut session.cpu {
                cpu.add(key, usage.cpu_us / n);
            }
            if let Some(net) = &mut session.net {
                net.add(key, usage.net_bytes / n);
            }
        }
    }

    /// `HOTKEYS START METRICS count [CPU] [NET] [COUNT k] [DURATION
    /// seconds] [SAMPLE ratio] [SLOTS count slot ...]`, with `args` after
    /// `START`.
    ///
    /// # Errors
    /// Returns Redis' errors for a session in progress and bad arguments.
    pub fn start(&self, args: &[Bytes]) -> Result<()> {
        if self.active() {
            bail!("ERR hotkey tracking session already in progress");
        }
        if args.len() < 2 || !args[0].eq_ignore_ascii_case(b"metrics") {
            bail!("ERR METRICS parameter is required");
        }
        let given = range(&args[1], 1, 2, "ERR METRICS count must be > 0 and <= 2")?;
        let mut metrics = Metrics::default();
        let names = args[2..].iter().take(usize::try_from(given)?);
        let mut parsed = 0;
        for name in names {
            if name.eq_ignore_ascii_case(b"cpu") {
                if metrics.cpu {
                    bail!("ERR METRICS CPU defined more than once!");
                }
                metrics.cpu = true;
            } else if name.eq_ignore_ascii_case(b"net") {
                if metrics.net {
                    bail!("ERR METRICS NET defined more than once!");
                }
                metrics.net = true;
            }
            parsed += 1;
        }
        if parsed != given {
            bail!("ERR METRICS count does not match number of metric types provided");
        }
        if metrics == Metrics::default() {
            bail!("ERR METRICS no valid metrics passed. Supported: CPU|NET");
        }
        let (mut count, mut duration_ms, mut sample_ratio) = (10, 0, 1);
        let mut i = 2 + usize::try_from(given)?;
        while i < args.len() {
            let option = &args[i];
            let value = args.get(i + 1);
            match value {
                Some(value) if option.eq_ignore_ascii_case(b"count") => {
                    count = range(value, 1, 64, "ERR COUNT must be between 1 and 64")?;
                }
                Some(value) if option.eq_ignore_ascii_case(b"duration") => {
                    duration_ms = range(
                        value,
                        0,
                        1_000_000,
                        "ERR DURATION must be between 0 and 1000000",
                    )? * 1000;
                }
                Some(value) if option.eq_ignore_ascii_case(b"sample") => {
                    sample_ratio = range(
                        value,
                        1,
                        i64::from(i32::MAX),
                        "ERR SAMPLE ratio must be positive",
                    )?;
                }
                Some(_) if option.eq_ignore_ascii_case(b"slots") => {
                    bail!("ERR SLOTS parameter cannot be used in non-cluster mode");
                }
                _ => bail!("ERR syntax error"),
            }
            i += 2;
        }
        let count = usize::try_from(count)?;
        // As Redis, which tracks ten times the keys it reports.
        let topk = |on: bool| on.then(|| TopK::new(count * 10));
        let id = self.last_id.get() + 1;
        self.last_id.set(id);
        *self.session.borrow_mut() = Some(Session {
            id,
            active: true,
            count,
            duration_ms,
            sample_ratio: u32::try_from(sample_ratio)?,
            start_ms: now_ms(),
            cpu_at_start: process_cpu_time(),
            cpu: topk(metrics.cpu),
            net: topk(metrics.net),
            all_cpu_us: 0,
            all_net_bytes: 0,
        });
        Ok(())
    }

    /// `HOTKEYS STOP`: whether a session was tracking, which it no longer
    /// does. Its results stay.
    pub fn stop(&self) -> bool {
        if !self.active() {
            return false;
        }
        let mut session = self.session.borrow_mut();
        let Some(session) = session.as_mut() else {
            return false;
        };
        session.active = false;
        session.duration_ms = now_ms().saturating_sub(session.start_ms);
        true
    }

    /// `HOTKEYS RESET`: drop the session's results.
    ///
    /// # Errors
    /// Returns an error while a session is tracking.
    pub fn reset(&self) -> Result<()> {
        if self.active() {
            bail!("ERR hotkey tracking session in progress, stop tracking first");
        }
        *self.session.borrow_mut() = None;
        Ok(())
    }

    /// `DEBUG HOTKEYS-SHIFT-START ms`: move the session's start `ms` into
    /// the past.
    ///
    /// # Errors
    /// Returns an error if no session was started.
    pub fn shift_start(&self, ms: i64) -> Result<()> {
        let mut session = self.session.borrow_mut();
        let Some(session) = session.as_mut() else {
            bail!("ERR HOTKEYS tracking was not started");
        };
        session.start_ms = session.start_ms.saturating_sub(ms);
        Ok(())
    }

    /// `HOTKEYS GET`, as Redis replies: one map in an array, or a null if
    /// no session was started.
    #[must_use]
    pub fn get(&self) -> Value {
        let now = now_ms();
        let mut session = self.session.borrow_mut();
        let Some(session) = session.as_mut() else {
            return Value::Null;
        };
        session.expire(now);
        let duration = if session.active {
            now.saturating_sub(session.start_ms)
        } else {
            session.duration_ms
        };
        let int = |n: u64| Value::Integer(i64::try_from(n).unwrap_or(i64::MAX));
        let field = |name: &str| Value::Bulk(name.to_owned());
        let mut map = vec![
            field("tracking-active"),
            Value::Integer(i64::from(session.active)),
            field("sample-ratio"),
            Value::Integer(i64::from(session.sample_ratio)),
            field("selected-slots"),
            Value::Array(vec![Value::Array(vec![
                Value::Integer(0),
                Value::Integer(LAST_SLOT),
            ])]),
            field("all-commands-all-slots-us"),
            int(session.all_cpu_us),
            field("net-bytes-all-commands-all-slots"),
            int(session.all_net_bytes),
            field("collection-start-time-unix-ms"),
            Value::Integer(session.start_ms),
            field("collection-duration-ms"),
            Value::Integer(duration),
        ];
        if session.cpu.is_some() {
            let (user, sys) = process_cpu_time();
            let (user0, sys0) = session.cpu_at_start;
            let ms = |d: Duration| int(u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
            map.extend([
                field("total-cpu-time-user-ms"),
                ms(user.saturating_sub(user0)),
                field("total-cpu-time-sys-ms"),
                ms(sys.saturating_sub(sys0)),
            ]);
        }
        if let Some(net) = &session.net {
            map.extend([field("total-net-bytes"), int(net.total)]);
        }
        let ranking = |topk: &TopK| {
            Value::Array(
                topk.top(session.count)
                    .into_iter()
                    .flat_map(|(key, weight)| [Value::BufBulk(key.to_vec()), int(weight)])
                    .collect(),
            )
        };
        if let Some(cpu) = &session.cpu {
            map.extend([field("by-cpu-time-us"), ranking(cpu)]);
        }
        if let Some(net) = &session.net {
            map.extend([field("by-net-bytes"), ranking(net)]);
        }
        Value::Array(vec![Value::Map(map)])
    }

    /// A pseudo-random number for sampling, from a xorshift generator
    /// seeded at random.
    fn next_random(&self) -> u64 {
        let mut x = self.random.get();
        if x == 0 {
            x = std::collections::hash_map::RandomState::new()
                .build_hasher()
                .finish()
                | 1;
        }
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.random.set(x);
        x
    }
}

/// `HOTKEYS HELP`.
pub const HELP: &[&str] = &[
    "HOTKEYS <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "START <METRICS count [CPU] [NET]> [COUNT k] [DURATION duration] [SAMPLE ratio] [SLOTS count slot...]",
    "    Starts hotkeys tracking with specified metrics.",
    "    * METRICS count [CPU] [NET]",
    "        Specify count of metrics and choose amongst:",
    "        - CPU: Track hotkeys by CPU time percentage",
    "        - NET: Track hotkeys by network bytes percentage",
    "    * COUNT k",
    "        Specifies the value of K for the top-K hotkeys tracking. Default: 10",
    "    * DURATION duration",
    "        Specifies tracking duration in seconds. 0 means tracking will continue until manually stopped. Default: 0",
    "    * SAMPLE ratio",
    "        Keys are tracked with probability 1/ratio. Default: 1 (tracks every key)",
    "    * SLOTS count slot...",
    "        Specify which slots to track keys from. Only available in cluster mode. Default: empty (track all slots)",
    "STOP",
    "    Stop hotkeys tracking. Results are still available via GET",
    "GET",
    "    Get results from hotkeys tracking.",
    "RESET",
    "    Reset memory used for hotkeys tracking. Tracking must have been stopped.",
    "    Results will no longer be available after this command.",
    "HELP",
    "    Print this help.",
];

/// An integer from `min` to `max`, or the error `message`, as Redis'
/// `getRangeLongFromObjectOrReply`.
fn range(arg: &[u8], min: i64, max: i64, message: &str) -> Result<i64> {
    std::str::from_utf8(arg)
        .ok()
        .and_then(data::string2ll)
        .filter(|n| (min..=max).contains(n))
        .ok_or_else(|| anyhow::anyhow!("{message}"))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// The CPU time this process has used, user then system, from
/// `/proc/self/stat`, or zero where there is none. The kernel counts it in
/// ticks of `USER_HZ`, which is 100 on Linux.
fn process_cpu_time() -> (Duration, Duration) {
    const TICK: Duration = Duration::from_millis(10);
    let Ok(stat) = std::fs::read_to_string("/proc/self/stat") else {
        return (Duration::ZERO, Duration::ZERO);
    };
    // The fields after the command name, which ends at the last `)`.
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .map_or(Vec::new(), |(_, rest)| rest.split_whitespace().collect());
    // `utime` and `stime` are fields 14 and 15; the state, field 3, is
    // the first here.
    let ticks = |i: usize| {
        fields
            .get(i)
            .and_then(|n| n.parse::<u32>().ok())
            .map_or(Duration::ZERO, |n| TICK * n)
    };
    (ticks(11), ticks(12))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    #[test]
    fn a_top_k_is_exact_while_it_holds_every_key() {
        let mut topk = TopK::new(3);
        topk.add(&key("a"), 5);
        topk.add(&key("b"), 7);
        topk.add(&key("a"), 4);
        topk.add(&key("c"), 0);
        assert_eq!(topk.top(10), vec![(&key("a"), 9), (&key("b"), 7)]);
        // Full, it keeps its keys when a new one adds nothing.
        topk.add(&key("c"), 1);
        topk.add(&key("d"), 0);
        assert_eq!(topk.weights.len(), 3);
        assert!(!topk.weights.contains_key(&key("d")));
        assert_eq!(topk.total, 17);
    }

    #[test]
    fn a_new_key_takes_the_place_of_the_lightest() {
        let mut topk = TopK::new(2);
        topk.add(&key("a"), 5);
        topk.add(&key("b"), 1);
        topk.add(&key("c"), 3);
        assert_eq!(topk.top(10), vec![(&key("a"), 5), (&key("c"), 4)]);
    }

    fn started(args: &str) -> HotKeys {
        let hotkeys = HotKeys::default();
        let args: Vec<Bytes> = args.split(' ').map(key).collect();
        hotkeys.start(&args).unwrap();
        hotkeys
    }

    fn all_cpu_us(hotkeys: &HotKeys) -> u64 {
        hotkeys.session.borrow().as_ref().unwrap().all_cpu_us
    }

    const USAGE: Usage = Usage {
        cpu_us: 10,
        net_bytes: 20,
    };

    #[test]
    fn a_command_measured_in_an_earlier_session_is_not_counted() {
        let hotkeys = started("METRICS 1 CPU");
        let earlier = hotkeys.tracking().unwrap();
        assert!(hotkeys.stop());
        hotkeys.reset().unwrap();
        hotkeys
            .start(&[key("METRICS"), key("1"), key("CPU")])
            .unwrap();
        let now = hotkeys.tracking().unwrap();
        assert_ne!(earlier, now);
        hotkeys.record(earlier, &[key("a")], USAGE);
        assert_eq!(all_cpu_us(&hotkeys), 0);
        hotkeys.record(now, &[key("a")], USAGE);
        assert_eq!(all_cpu_us(&hotkeys), 10);
    }

    #[test]
    fn a_command_ending_after_the_duration_is_not_counted() {
        let hotkeys = started("METRICS 1 CPU DURATION 1");
        let id = hotkeys.tracking().unwrap();
        hotkeys.shift_start(2000).unwrap();
        hotkeys.record(id, &[key("a")], USAGE);
        assert_eq!(all_cpu_us(&hotkeys), 0);
        assert_eq!(hotkeys.tracking(), None);
    }

    #[test]
    fn shifting_the_start_by_any_amount_does_not_panic() {
        for ms in [i64::MAX, i64::MIN] {
            let hotkeys = started("METRICS 1 CPU DURATION 1");
            hotkeys.shift_start(ms).unwrap();
            let _ = hotkeys.get();
            let _ = hotkeys.tracking();
            let _ = hotkeys.stop();
            let _ = hotkeys.get();
        }
    }

    #[test]
    fn cpu_time_reads_from_proc() {
        let (user, _) = process_cpu_time();
        // Spinning a little makes the count move on Linux; elsewhere it
        // stays zero.
        let mut x = 0u64;
        for i in 0..20_000_000u64 {
            x = x.wrapping_add(i * i);
        }
        assert!(x > 0);
        let (later, _) = process_cpu_time();
        assert!(later >= user);
    }
}
