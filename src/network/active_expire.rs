//! The active expire cycle, as Redis' `activeExpireCycle` runs it: a slow
//! cycle `hz` times a second, from `serverCron`, and a fast one at the end
//! of a client's batch, as Redis runs one in `beforeSleep`. Each samples
//! the keys with an expiry of a few databases, drops those that have
//! expired, and sends a `DEL` for each to replicas and the AOF, as Redis'
//! `deleteExpiredKeyAndPropagate` does. Only a leader whose expiry is not
//! held runs it: a replica waits for its leader's `DEL`s.

use std::cell::Cell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use tokio::task::AbortHandle;

use crate::config::Config;
use crate::data::{idmp, ExpiryMode};

use super::info::Info;
use super::server;

/// Redis' `CONFIG_DEFAULT_HZ`.
pub const DEFAULT_HZ: u32 = 10;
/// Redis' `CONFIG_MIN_HZ` and `CONFIG_MAX_HZ`, which `hz` is clamped to.
const HZ_RANGE: (u32, u32) = (1, 500);
/// Redis' `ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP`.
const KEYS_PER_LOOP: usize = 20;
/// Redis' `ACTIVE_EXPIRE_CYCLE_FAST_DURATION`, in microseconds.
const FAST_DURATION_US: u64 = 1000;
/// Redis' `ACTIVE_EXPIRE_CYCLE_SLOW_TIME_PERC`.
const SLOW_TIME_PERC: u64 = 25;
/// Redis' `ACTIVE_EXPIRE_CYCLE_ACCEPTABLE_STALE`.
const ACCEPTABLE_STALE: usize = 10;
/// Redis' `CRON_DBS_PER_CALL`.
const DBS_PER_CALL: usize = 16;
/// `0.98` to the powers 1 to 16, as Redis' `avg_ttl_factor` has them.
const AVG_TTL_FACTOR: [f64; 16] = [
    0.98, 0.9604, 0.941_192, 0.922_368, 0.903_921, 0.885_842, 0.868_126, 0.850_763, 0.833_748,
    0.817_073, 0.800_731, 0.784_717, 0.769_022, 0.753_642, 0.738_569, 0.723_798,
];

/// Which cycle runs, as Redis' `ACTIVE_EXPIRE_CYCLE_SLOW` and `_FAST`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Cycle {
    Slow,
    Fast,
}

/// The cycle's settings, the state it keeps between runs, and its stats.
pub struct ActiveExpire {
    /// `hz`, clamped as Redis' `updateHZ` clamps it. Redis' `dynamic-hz`,
    /// which raises it while many clients are connected, is not modelled.
    hz: Cell<u32>,
    /// `active-expire-effort`, from 1 to 10.
    effort: Cell<u32>,
    /// Off after `DEBUG SET-ACTIVE-EXPIRE 0`, as Redis'
    /// `active_expire_enabled`.
    enabled: Cell<bool>,
    /// The next database to sample, as the static `current_db` of
    /// `activeExpireCycle`.
    current_db: Cell<usize>,
    /// Whether the last cycle ran out of time.
    timelimit_exit: Cell<bool>,
    /// When the last fast cycle began.
    last_fast_cycle: Cell<Option<Instant>>,
    /// `EXEC`s running, which the cycle waits for: their writes reach
    /// replicas and the AOF as one block once they end, so a `DEL` sent
    /// in between would land before writes made earlier.
    execs: Cell<usize>,
    /// The running estimate of the share of keys with an expiry that have
    /// expired, as Redis' `stat_expired_stale_perc`.
    stale_perc: Cell<f64>,
    /// How many cycles ran out of time, as Redis'
    /// `stat_expired_time_cap_reached_count`.
    time_cap_reached: Cell<u64>,
    /// The time spent in cycles, as Redis' `stat_expire_cycle_time_used`.
    time_used: Cell<Duration>,
    /// Keys the cycle dropped, as Redis' `stat_expiredkeys_active`.
    expired: Cell<u64>,
}

impl Default for ActiveExpire {
    fn default() -> Self {
        Self {
            hz: Cell::new(DEFAULT_HZ),
            effort: Cell::new(1),
            enabled: Cell::new(true),
            current_db: Cell::new(0),
            timelimit_exit: Cell::new(false),
            last_fast_cycle: Cell::new(None),
            execs: Cell::new(0),
            stale_perc: Cell::new(0.0),
            time_cap_reached: Cell::new(0),
            time_used: Cell::new(Duration::ZERO),
            expired: Cell::new(0),
        }
    }
}

/// Holds the cycle off while an `EXEC` runs; see
/// [`ActiveExpire::hold_for_exec`].
pub struct ExecHold(Rc<ActiveExpire>);

impl Drop for ExecHold {
    fn drop(&mut self) {
        self.0.execs.set(self.0.execs.get() - 1);
    }
}

/// The cycle's settings for an `active-expire-effort`, as
/// `activeExpireCycle` scales them.
struct Effort {
    keys_per_loop: usize,
    fast_duration: Duration,
    slow_time_perc: u64,
    acceptable_stale: usize,
}

impl Effort {
    fn new(effort: u32) -> Self {
        let effort = effort.saturating_sub(1);
        Self {
            keys_per_loop: KEYS_PER_LOOP + KEYS_PER_LOOP / 4 * effort as usize,
            fast_duration: Duration::from_micros(
                FAST_DURATION_US + FAST_DURATION_US / 4 * u64::from(effort),
            ),
            slow_time_perc: SLOW_TIME_PERC + 2 * u64::from(effort),
            acceptable_stale: ACCEPTABLE_STALE.saturating_sub(effort as usize),
        }
    }
}

impl ActiveExpire {
    #[must_use]
    pub fn hz(&self) -> u32 {
        self.hz.get()
    }

    /// Set `hz`, clamped from 1 to 500 as Redis' `updateHZ` clamps it.
    pub fn set_hz(&self, hz: i64) {
        let (min, max) = HZ_RANGE;
        let hz = u32::try_from(hz.clamp(i64::from(min), i64::from(max))).unwrap_or(min);
        self.hz.set(hz);
    }

    #[must_use]
    pub fn effort(&self) -> u32 {
        self.effort.get()
    }

    /// Set `active-expire-effort`, which `CONFIG SET` keeps from 1 to 10.
    pub fn set_effort(&self, effort: i64) {
        self.effort
            .set(u32::try_from(effort.clamp(1, 10)).unwrap_or(1));
    }

    /// Turn the cycle on or off, as `DEBUG SET-ACTIVE-EXPIRE` does.
    pub fn set_enabled(&self, on: bool) {
        self.enabled.set(on);
    }

    /// How long the slow cycle waits between runs: a tick of `hz`.
    #[must_use]
    pub fn period(&self) -> Duration {
        Duration::from_secs(1) / self.hz()
    }

    /// Hold the cycle off until the returned guard drops, while an `EXEC`
    /// runs, which may yield between its commands.
    #[must_use]
    pub fn hold_for_exec(self: &Rc<Self>) -> ExecHold {
        self.execs.set(self.execs.get() + 1);
        ExecHold(Rc::clone(self))
    }
}

/// Run a cycle of `kind`, as Redis' `activeExpireCycle`, if this server
/// may expire keys now: it is a leader, the cycle is on, and expiry is
/// not held, as Redis pauses it (`PAUSE_ACTION_EXPIRE`) during a
/// `CLIENT PAUSE`, a failover or a shutdown. Nor does it run while an
/// `EXEC` runs or another client has changes still to send, whose
/// `DEL`s and pops must reach replicas and the AOF before any it sends.
/// On a replica the slow cycle expires instead the keys its own clients
/// gave an expiry (see [`expire_replica_keys`]).
pub fn run(config: &Config, kind: Cycle) {
    let state = &config.active_expire;
    // Nor while a dataset loads, as Redis runs no cycle then.
    if !state.enabled.get() || config.loading.active() {
        return;
    }
    if !config.role.is_leader() {
        if kind == Cycle::Slow {
            expire_replica_keys(config);
        }
        return;
    }
    let effort = Effort::new(state.effort());
    // First, to spare most batches a clock read.
    if kind == Cycle::Fast && !state.may_be_stale(&effort) {
        return;
    }
    let start = Instant::now();
    if kind == Cycle::Fast && !state.fast_cycle_due(&effort, start) {
        return;
    }
    let dbs = &config.dbs;
    if dbs.expiry_mode() != ExpiryMode::Drop || state.execs.get() > 0 || !dbs.list_effects_taken() {
        return;
    }
    if kind == Cycle::Fast {
        state.last_fast_cycle.set(Some(start));
    }
    let count = dbs.len();
    // All databases if the last cycle ran out of time.
    let dbs_per_call = if state.timelimit_exit.get() {
        count
    } else {
        DBS_PER_CALL.min(count)
    };
    let timelimit = match kind {
        Cycle::Fast => effort.fast_duration,
        Cycle::Slow => Duration::from_micros(
            (effort.slow_time_perc * 1_000_000 / u64::from(state.hz()) / 100).max(1),
        ),
    };
    state.timelimit_exit.set(false);
    let mut pass = Pass {
        effort,
        start,
        timelimit,
        iteration: 0,
        sampled: 0,
        expired: 0,
    };
    let mut dbs_performed = 0;
    let mut tried = 0;
    while dbs_performed < dbs_per_call && !state.timelimit_exit.get() && tried < count {
        tried += 1;
        let index = state.current_db.get() % count;
        // On to the next now, so a database that takes all the time does
        // not keep the others waiting.
        state.current_db.set(index + 1);
        if dbs.db(index).volatile_count() > 0 {
            dbs_performed += 1;
        }
        pass.expire_db(config, index);
    }
    state.finish(config, &pass);
}

/// One cycle under way: its settings and limit, and what it found so far.
struct Pass {
    effort: Effort,
    start: Instant,
    timelimit: Duration,
    /// Samples taken, in every database, as Redis' `iteration`.
    iteration: u64,
    sampled: usize,
    expired: usize,
}

impl Pass {
    /// Sample database `index` while many of the keys sampled had expired,
    /// as the inner loop of Redis' `activeExpireCycle`, keeping its average
    /// TTL, and stop once out of time.
    fn expire_db(&mut self, config: &Config, index: usize) {
        let state = &config.active_expire;
        let store = config.dbs.db(index);
        let (mut ttl_sum, mut ttl_samples, mut avg_updates) = (0u64, 0usize, 0usize);
        loop {
            self.iteration += 1;
            let size = store.volatile_count();
            if size == 0 {
                store.reset_avg_ttl();
                return;
            }
            let num = size.min(self.effort.keys_per_loop);
            let sample = store.sample_expired(num, idmp::now_ms(), |key| {
                send_del(config, index, key);
            });
            self.sampled += sample.sampled;
            self.expired += sample.expired;
            // Expiries reach `i64::MAX` ms, so a few such TTLs overflow.
            ttl_sum = ttl_sum.saturating_add(sample.ttl_sum);
            ttl_samples += sample.ttl_samples;
            if sample.ttl_samples > 0 {
                avg_updates += 1;
            }
            let repeat = !sample.done
                && (sample.sampled == 0
                    || sample.expired * 100 / sample.sampled > self.effort.acceptable_stale);
            let checkpoint = self.iteration.is_multiple_of(16);
            if checkpoint || !repeat {
                if ttl_samples > 0 {
                    let factor = AVG_TTL_FACTOR[avg_updates.clamp(1, 16) - 1];
                    store.update_avg_ttl(ttl_sum / ttl_samples as u64, factor);
                    (ttl_sum, ttl_samples, avg_updates) = (0, 0, 0);
                }
                if checkpoint && self.start.elapsed() > self.timelimit {
                    state.timelimit_exit.set(true);
                    state.time_cap_reached.set(state.time_cap_reached.get() + 1);
                    return;
                }
            }
            if !repeat {
                return;
            }
        }
    }
}

impl ActiveExpire {
    /// As in Redis, not again within twice a fast cycle's duration.
    fn fast_cycle_due(&self, effort: &Effort, now: Instant) -> bool {
        self.last_fast_cycle
            .get()
            .is_none_or(|last| now >= last + effort.fast_duration * 2)
    }

    /// As in Redis, a fast cycle runs only if the last cycle ran out of time or
    /// many keys may have expired.
    fn may_be_stale(&self, effort: &Effort) -> bool {
        #[allow(clippy::cast_precision_loss)]
        let acceptable = effort.acceptable_stale as f64;
        self.timelimit_exit.get() || self.stale_perc.get() * 100.0 >= acceptable
    }

    /// Account for the cycle `pass` once it ends.
    fn finish(&self, config: &Config, pass: &Pass) {
        if pass.expired > 0 {
            self.expired.set(self.expired.get() + pass.expired as u64);
            // The `DEL`s are written now, as Redis writes the AOF before it
            // sleeps, so no reply that saw a key gone goes out before them.
            // A failure is left to the AOF's retry, and refuses writes
            // meanwhile.
            if let Some(aof) = config.aof.writer() {
                let _ = aof.flush();
            }
        }
        let elapsed = pass.start.elapsed();
        self.time_used.set(self.time_used.get() + elapsed);
        config.latency.add_sample_if_needed("expire-cycle", elapsed);
        #[allow(clippy::cast_precision_loss)]
        let current = if pass.sampled > 0 {
            pass.expired as f64 / pass.sampled as f64
        } else {
            0.0
        };
        self.stale_perc
            .set(current * 0.05 + self.stale_perc.get() * 0.95);
    }
}

/// Expire the keys a writable replica's own clients gave an expiry, as
/// Redis' `expireSlaveKeys`: its leader never sends their `DEL`s, as it
/// never had them. Not while the replica holds expiry back otherwise, as
/// while it loads, nor while an `EXEC` runs or another client has changes
/// still to log. Each `DEL` goes to the AOF only: a replica sends nothing
/// to its own replicas, as in Redis.
fn expire_replica_keys(config: &Config) {
    let state = &config.active_expire;
    let dbs = &config.dbs;
    if dbs.replica_keys_tracked() == 0
        || dbs.expiry_mode() != ExpiryMode::Hide
        || state.execs.get() > 0
        || !dbs.list_effects_taken()
    {
        return;
    }
    let aof = config.aof.writer();
    let expired = dbs.expire_replica_keys(idmp::now_ms(), |db, key| {
        if let Some(aof) = &aof {
            aof.append_in(db, &server::del_frame([key]));
        }
    });
    if expired > 0 {
        state.expired.set(state.expired.get() + expired as u64);
        if let Some(aof) = &aof {
            let _ = aof.flush();
        }
    }
}

/// Run the slow cycle `hz` times a second, as Redis' `databasesCron`, until
/// aborted. `hz` is read again each tick, as `CONFIG SET` may change it.
pub(super) fn spawn_cron(config: Config) -> AbortHandle {
    tokio::task::spawn_local(async move {
        loop {
            tokio::time::sleep(config.active_expire.period()).await;
            run(&config, Cycle::Slow);
            // So `BCAST` clients hear of the keys that expired.
            config.tracker.before_sleep();
        }
    })
    .abort_handle()
}

/// Send the `DEL` for `key`, dropped from database `db`, to replicas and
/// the AOF, as Redis' `propagateDeletion` does with `lazyfree-lazy-expire`
/// off, its default.
fn send_del(config: &Config, db: usize, key: &[u8]) {
    let frame = server::del_frame([key]);
    config.replication.publish_in(db, &frame);
    if let Some(aof) = config.aof.writer() {
        aof.append_in(db, &frame);
    }
}

/// Count expiries from zero again, as `CONFIG RESETSTAT` does.
pub(crate) fn reset_stats(config: &Config) {
    let state = &config.active_expire;
    config.dbs.reset_expired_keys();
    state.expired.set(0);
    state.stale_perc.set(0.0);
    state.time_cap_reached.set(0);
    state.time_used.set(Duration::ZERO);
}

/// The expiry fields of `INFO`'s stats section, in the order Redis 8.12
/// gives them. Fields expire only with their keys here, so the subkey
/// counts stay 0.
pub(super) fn info(config: &Config, info: &mut Info) {
    let state = &config.active_expire;
    info.field("expired_subkeys", 0);
    info.field("expired_subkeys_active", 0);
    info.field("expired_keys", config.dbs.expired_keys());
    info.field("expired_keys_active", state.expired.get());
    info.field(
        "expired_stale_perc",
        format_args!("{:.2}", state.stale_perc.get() * 100.0),
    );
    info.field(
        "expired_time_cap_reached_count",
        state.time_cap_reached.get(),
    );
    info.field(
        "expire_cycle_cpu_milliseconds",
        state.time_used.get().as_millis(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effort_scales_the_cycle_as_redis_does() {
        let low = Effort::new(1);
        assert_eq!(low.keys_per_loop, 20);
        assert_eq!(low.fast_duration, Duration::from_micros(1000));
        assert_eq!((low.slow_time_perc, low.acceptable_stale), (25, 10));
        let high = Effort::new(10);
        assert_eq!(high.keys_per_loop, 65);
        assert_eq!(high.fast_duration, Duration::from_micros(3250));
        assert_eq!((high.slow_time_perc, high.acceptable_stale), (43, 1));
    }

    #[test]
    fn hz_is_clamped_as_redis_clamps_it() {
        let state = ActiveExpire::default();
        assert_eq!(state.hz(), 10);
        state.set_hz(0);
        assert_eq!(state.hz(), 1);
        state.set_hz(i64::from(i32::MAX));
        assert_eq!(state.hz(), 500);
        assert_eq!(state.period(), Duration::from_millis(2));
    }
}
