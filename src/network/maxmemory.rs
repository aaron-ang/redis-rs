//! `maxmemory` and the eviction it calls for, as Redis' `evict.c` runs it:
//! before each command, and from the cron, keys are evicted under the
//! `maxmemory-policy` until the memory used is back under the limit, and
//! a command flagged `denyoom` is refused if it cannot be.
//!
//! The memory used is what the process has allocated, as the counting
//! allocator in [`crate::alloc`] keeps it: the size classes jemalloc hands
//! out, much as Redis' `zmalloc_used_memory` counts them. What replicas
//! have yet to take and the AOF buffer do not count toward the limit, as
//! in Redis; nor do evicted values a snapshot being written still holds,
//! which Redis' forked child would hold instead.

use std::cell::{Cell, RefCell};
use std::time::{Duration, Instant};

use crate::alloc;
use crate::config::Config;
use crate::data::{self, Classes, EvictionPool, Policy, Victim};

use super::info::Info;
use super::server;

/// What the evictions before a command came to, as Redis'
/// `performEvictions` returns it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Evicted {
    /// Under the limit, or eviction is not safe here.
    Ok,
    /// Still over the limit, evicting in the background.
    Running,
    /// Over the limit, with nothing the policy may evict.
    Fail,
}

/// How often the loop checks the time and, with lazy freeing, the memory
/// used, as Redis does every 16 keys.
const CHECK_EVERY: usize = 16;

/// Over the limit by at most the limit divided by this, the memory used is
/// tolerated when only blessed keys are left to evict, as Redis'
/// `EVICTION_OVERUSE_DIVISOR`: up to 1.25 times `maxmemory`.
const EVICTION_OVERUSE_DIVISOR: u64 = 4;

/// The `maxmemory` settings, the eviction pool and the eviction counts,
/// which every client shares.
pub struct Maxmemory {
    /// The limit, `maxmemory`, in bytes, or 0 for no limit.
    limit: Cell<u64>,
    /// `maxmemory-samples`: the keys sampled from each database for each
    /// eviction.
    samples: Cell<u32>,
    /// `maxmemory-eviction-tenacity`: how long one round may run.
    tenacity: Cell<u32>,
    /// `replica-ignore-maxmemory`: whether a replica leaves eviction to
    /// its leader.
    replica_ignore: Cell<bool>,
    /// `lazyfree-lazy-eviction`: whether an evicted value is freed in the
    /// background, and its deletion propagated as `UNLINK`.
    lazy: Cell<bool>,
    /// The best candidates sampled so far, as Redis' `EvictionPoolLRU`.
    pool: RefCell<EvictionPool>,
    /// The keys evicted since the server started: `evicted_keys`.
    evicted_keys: Cell<u64>,
    /// When the memory used last went over the limit and stayed so, as
    /// Redis' `stat_last_eviction_exceeded_time`.
    exceeded_since: Cell<Option<Instant>>,
    /// The time spent over the limit before the current stretch, which
    /// `total_eviction_exceeded_time` adds to.
    exceeded_total: Cell<Duration>,
    /// Whether a background round is scheduled, as Redis'
    /// `isEvictionProcRunning`.
    running: Cell<bool>,
    /// Whether a lower limit was set, for the cron to evict down to.
    lowered: Cell<bool>,
    /// The bytes evicted values that a snapshot being written may still
    /// hold were counted as: not freed until the snapshot is done, so not
    /// counted toward the limit until then. What a snapshot lets go of as
    /// it goes is freed on its thread, which counts it only once done.
    retained_bytes: Cell<usize>,
}

impl Default for Maxmemory {
    fn default() -> Self {
        Self {
            limit: Cell::new(0),
            samples: Cell::new(5),
            tenacity: Cell::new(10),
            replica_ignore: Cell::new(true),
            lazy: Cell::new(false),
            pool: RefCell::default(),
            evicted_keys: Cell::new(0),
            exceeded_since: Cell::new(None),
            exceeded_total: Cell::new(Duration::ZERO),
            running: Cell::new(false),
            lowered: Cell::new(false),
            retained_bytes: Cell::new(0),
        }
    }
}

impl Maxmemory {
    #[must_use]
    pub fn limit(&self) -> u64 {
        self.limit.get()
    }

    /// Set `maxmemory`. A limit under the memory used now is evicted down
    /// to by the cron, as Redis' `updateMaxmemory` starts its eviction
    /// timer.
    pub fn set_limit(&self, limit: u64) {
        self.limit.set(limit);
        self.lowered.set(limit != 0);
    }

    #[must_use]
    pub fn samples(&self) -> u32 {
        self.samples.get()
    }

    pub fn set_samples(&self, samples: u32) {
        self.samples.set(samples);
    }

    #[must_use]
    pub fn tenacity(&self) -> u32 {
        self.tenacity.get()
    }

    pub fn set_tenacity(&self, tenacity: u32) {
        self.tenacity.set(tenacity);
    }

    #[must_use]
    pub fn replica_ignore(&self) -> bool {
        self.replica_ignore.get()
    }

    pub fn set_replica_ignore(&self, on: bool) {
        self.replica_ignore.set(on);
    }

    #[must_use]
    pub fn lazy(&self) -> bool {
        self.lazy.get()
    }

    pub fn set_lazy(&self, on: bool) {
        self.lazy.set(on);
    }

    /// Forget the candidates sampled so far, as when the policy changes,
    /// which scores them differently.
    pub fn clear_pool(&self) {
        self.pool.borrow_mut().clear();
    }

    /// The keys evicted since the server started: `evicted_keys`.
    #[must_use]
    pub fn evicted_keys(&self) -> u64 {
        self.evicted_keys.get()
    }

    /// Count evictions, and the time over the limit, from zero again, as
    /// `CONFIG RESETSTAT` does: a time over it still goes on from now.
    pub fn reset_stats(&self) {
        self.evicted_keys.set(0);
        self.exceeded_total.set(Duration::ZERO);
        if self.exceeded_since.get().is_some() {
            self.exceeded_since.set(Some(Instant::now()));
        }
    }

    /// `total_eviction_exceeded_time` and `current_eviction_exceeded_time`,
    /// in milliseconds, as `INFO stats` shows them.
    #[must_use]
    pub fn exceeded_ms(&self) -> (u128, u128) {
        let current = self
            .exceeded_since
            .get()
            .map_or(Duration::ZERO, |since| since.elapsed());
        (
            (self.exceeded_total.get() + current).as_millis(),
            current.as_millis(),
        )
    }

    /// The bytes of evicted values a snapshot may still hold, forgotten
    /// once no snapshot is alive: what they held is freed by then, or
    /// still held by a key, as `COPY` shares a value, and so counts as the
    /// keyspace's.
    fn retained(&self) -> usize {
        if !data::snapshots_alive() {
            self.retained_bytes.set(0);
        }
        self.retained_bytes.get()
    }

    /// The time one round may run for, as Redis' `evictionTimeLimitUs`,
    /// or `None` for no limit.
    fn time_limit(&self) -> Option<Duration> {
        let tenacity = self.tenacity.get();
        if tenacity <= 10 {
            Some(Duration::from_micros(50 * u64::from(tenacity)))
        } else if tenacity < 100 {
            let us = 500.0 * 1.15f64.powi(i32::try_from(tenacity).unwrap_or(100) - 10);
            Some(Duration::from_secs_f64(us / 1e6))
        } else {
            None
        }
    }

    /// Note the outcome of a round in the exceeded times, as Redis'
    /// `update_metrics`.
    fn note(&self, result: Evicted) -> Evicted {
        match (result, self.exceeded_since.get()) {
            (Evicted::Ok, Some(since)) => {
                self.exceeded_total
                    .set(self.exceeded_total.get() + since.elapsed());
                self.exceeded_since.set(None);
            }
            (Evicted::Running | Evicted::Fail, None) => {
                self.exceeded_since.set(Some(Instant::now()));
            }
            _ => {}
        }
        result
    }
}

/// The memory used, as `INFO`'s `used_memory`: what the process has
/// allocated, or 0 where the counting allocator is not installed, as in
/// the tests that run the server in process.
#[must_use]
pub(crate) fn used_memory() -> u64 {
    alloc::used_memory().map_or(0, |used| used as u64)
}

/// What does not count toward the limit, as `INFO`'s
/// `mem_not_counted_for_evict` and Redis' `freeMemoryGetNotCountedMemory`:
/// the replication stream queued for replicas beyond what they share, the
/// AOF buffer, snapshots encoded for replicas, and evicted values a
/// snapshot still holds.
pub(crate) fn not_counted(config: &Config) -> u64 {
    let replicas = config.replication.max_queued();
    let aof = config.aof.writer().map_or(0, |aof| aof.buffer_len());
    (replicas + aof + alloc::exempt_memory() + config.maxmemory.retained()) as u64
}

/// The eviction counts of `INFO stats`, in the order Redis gives them.
pub(crate) fn info_stats(config: &Config, info: &mut Info) {
    let maxmemory = &config.maxmemory;
    let (total, current) = maxmemory.exceeded_ms();
    info.field("evicted_keys", maxmemory.evicted_keys());
    info.field("blessed_keys", config.dbs.blessed_keys());
    info.field("evicted_clients", config.clients.evicted());
    info.field("total_eviction_exceeded_time", total);
    info.field("current_eviction_exceeded_time", current);
}

/// How many bytes must be freed to get back under the limit, or `None` if
/// the memory used is under it, as Redis' `getMaxmemoryState`.
fn to_free(config: &Config) -> Option<u64> {
    let limit = config.maxmemory.limit();
    if limit == 0 {
        return None;
    }
    let used = used_memory();
    if used <= limit {
        return None;
    }
    let used = used.saturating_sub(not_counted(config));
    (used > limit).then(|| used - limit)
}

/// Whether [`perform_evictions`] would do nothing.
pub(crate) fn is_settled(config: &Config) -> bool {
    config.maxmemory.limit() == 0
        || (config.maxmemory.exceeded_since.get().is_none() && to_free(config).is_none())
}

/// Whether this server evicts at all now, as Redis'
/// `isSafeToPerformEvictions`: a replica leaves it to its leader unless
/// `replica-ignore-maxmemory` is off, and none evicts while clients are
/// paused, as an eviction is a write the pause holds back, nor while a
/// dataset loads, so an eviction already under way stops once a `DEBUG
/// RELOAD` starts.
fn safe(config: &Config) -> bool {
    (config.role.is_leader() || !config.maxmemory.replica_ignore())
        && !config.clients.holds(true)
        && !config.loading.active()
}

/// How one round of evictions ended.
enum Round {
    /// Under the limit before evicting anything.
    Under,
    /// Under the limit, or nothing more to evict.
    Done(Evicted),
    /// Out of time while still over the limit.
    TimedOut,
}

/// Evict keys until the memory used is under the limit, as Redis'
/// `performEvictions` does before each command: for at most the time
/// `maxmemory-eviction-tenacity` allows, then in the background. Each
/// evicted key is propagated as a `DEL`, or an `UNLINK` with
/// `lazyfree-lazy-eviction`, on its own.
pub(crate) fn perform_evictions(config: &Config) -> Evicted {
    let maxmemory = &config.maxmemory;
    if maxmemory.limit() == 0 || !safe(config) {
        return Evicted::Ok;
    }
    let result = match evict_round(config) {
        // As Redis, which checks the background round only once it has
        // evicted.
        Round::Under => Evicted::Ok,
        Round::TimedOut => {
            start_background(config);
            Evicted::Running
        }
        // As Redis, under the limit while a background round is scheduled
        // still counts as evicting.
        Round::Done(Evicted::Ok) if maxmemory.running.get() => Evicted::Running,
        Round::Done(result) => result,
    };
    maxmemory.note(result)
}

/// One round of [`perform_evictions`].
fn evict_round(config: &Config) -> Round {
    let maxmemory = &config.maxmemory;
    let Some(needed) = to_free(config) else {
        return Round::Under;
    };
    let started = Instant::now();
    let time_limit = maxmemory.time_limit();
    // As Redis, which waits for the background only when a policy that
    // evicts runs out of keys.
    if config.dbs.policy() == Policy::NoEviction {
        return Round::Done(Evicted::Fail);
    }
    // What earlier commands left to propagate goes first, so each `DEL`
    // stands alone.
    super::server::propagate_pending(config);
    let samples = maxmemory.samples() as usize;
    let lazy = maxmemory.lazy();
    let mut freed: u64 = 0;
    let mut keys = 0;
    while freed < needed {
        let victim = config
            .dbs
            .pick_victim(&mut maxmemory.pool.borrow_mut(), samples);
        let (db, key) = match victim {
            Victim::Key(db, key) => (db, key),
            Victim::None => return cant_free(config, started, time_limit),
            Victim::Blessed => {
                return tolerate_blessed(config, cant_free(config, started, time_limit));
            }
        };
        let before = used_memory();
        let Some(evicted) = config.dbs.db(db).evict(&key, lazy) else {
            continue;
        };
        let measured = before.saturating_sub(used_memory());
        // As Redis, after it measured what the deletion freed.
        config.dbs.db(db).notify(Classes::EVICTED, "evicted", &key);
        // A value freed in the background, or that a snapshot still holds,
        // frees nothing yet: it counts as `MEMORY USAGE` estimates it.
        // Otherwise `size` is 0, and what the allocator saw is all.
        freed += measured.max(evicted.size as u64);
        if evicted.held {
            maxmemory
                .retained_bytes
                .set(maxmemory.retained_bytes.get() + evicted.size);
        }
        maxmemory.evicted_keys.set(maxmemory.evicted_keys.get() + 1);
        server::propagate_evicted(config, db, &key, lazy);
        keys += 1;
        if keys % CHECK_EVERY == 0 {
            // What the background has freed by now counts.
            if lazy && to_free(config).is_none() {
                break;
            }
            if time_limit.is_some_and(|limit| started.elapsed() > limit) {
                return Round::TimedOut;
            }
        }
    }
    Round::Done(Evicted::Ok)
}

/// Nothing is left to evict: wait a little for what the background is
/// still freeing, as Redis' `cant_free` does, in case that brings the
/// memory used under the limit. The wait is on the command thread, as in
/// Redis, and lasts no longer than the round may run.
fn cant_free(config: &Config, started: Instant, time_limit: Option<Duration>) -> Round {
    let nap = time_limit.map_or(Duration::from_millis(1), |limit| {
        limit.min(Duration::from_millis(1))
    });
    while config.dbs.lazy_free_pending() > 0
        && time_limit.is_none_or(|limit| started.elapsed() < limit)
    {
        if to_free(config).is_none() {
            // As Redis, `OK` even while a background round is scheduled.
            return Round::Under;
        }
        std::thread::sleep(nap);
    }
    Round::Done(Evicted::Fail)
}

/// A round that failed because only blessed keys were left to evict
/// counts as done while the memory used stays within a quarter of the
/// limit over it, as Redis 8.12 tolerates up to 1.25 times `maxmemory`
/// rather than fail writes for a limit the blessing raised. Past that the
/// round fails, as any other.
fn tolerate_blessed(config: &Config, round: Round) -> Round {
    let limit = config.maxmemory.limit();
    match round {
        Round::Done(Evicted::Fail)
            if to_free(config).is_none_or(|over| over <= limit / EVICTION_OVERUSE_DIVISOR) =>
        {
            Round::Done(Evicted::Ok)
        }
        round => round,
    }
}

/// Keep evicting in the background, a round at a time between the
/// commands of other clients, as Redis' `evictionTimeProc`, until under
/// the limit or nothing is left to evict.
fn start_background(config: &Config) {
    if config.maxmemory.running.replace(true) {
        return;
    }
    let config = config.clone();
    tokio::task::spawn_local(async move {
        loop {
            tokio::task::yield_now().await;
            if config.maxmemory.limit() == 0 || !safe(&config) {
                break;
            }
            let result = match evict_round(&config) {
                Round::Under => Evicted::Ok,
                Round::Done(result) => result,
                Round::TimedOut => continue,
            };
            config.maxmemory.running.set(false);
            config.maxmemory.note(result);
            return;
        }
        config.maxmemory.running.set(false);
        config.maxmemory.note(Evicted::Ok);
    });
}

/// The cron's part, every 100 ms: evict down to a limit just lowered, as
/// Redis' `updateMaxmemory` starts its timer, down to the limit on a
/// replica that evicts, whose leader's writes pass no check of their own,
/// and let go of evicted values a snapshot no longer holds.
pub(crate) fn cron(config: &Config) {
    let maxmemory = &config.maxmemory;
    let lowered = maxmemory.lowered.replace(false);
    if maxmemory.limit() == 0 || maxmemory.running.get() {
        maxmemory.retained();
        return;
    }
    if lowered || !config.role.is_leader() || maxmemory.retained() > 0 {
        perform_evictions(config);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As Redis' `evictionTimeLimitUs`.
    #[test]
    fn tenacity_sets_the_time_a_round_may_run() {
        let maxmemory = Maxmemory::default();
        for (tenacity, us) in [
            (0, Some(0)),
            (10, Some(500)),
            (11, Some(575)),
            (99, Some(126_205_358)),
            (100, None),
        ] {
            maxmemory.set_tenacity(tenacity);
            let limit = maxmemory.time_limit().map(|limit| limit.as_micros());
            match (limit, us) {
                (Some(limit), Some(us)) if us > 1_000_000 => {
                    assert!(limit.abs_diff(us) < 1_000_000, "{tenacity}");
                }
                (limit, us) => assert_eq!(limit, us, "{tenacity}"),
            }
        }
    }
}
