//! What eviction needs from the keyspace, as Redis' `evict.c` has it: the
//! clock each key keeps for its policy (when it was last read, how often
//! it is read, or when it was last written), and the choice of the key to
//! evict next, from a pool of the best candidates of a few keys sampled
//! from each database.
//!
//! ```text
//!  db 0      db 1  ...  db n
//!    \         |         /       a few keys sampled from each
//!     v        v        v
//! [ worst  ...  ...  best ]      the pool, ordered by score
//!                      |
//!                      v
//!                    evict       the best one still in its database
//! ```
//!
//! A better candidate goes in by score. While the pool has room, those better than
//! it shift right. A full pool drops its worst, and those worse than it shift left.
//! The pool is kept between evictions, so good candidates add up.

use std::cell::Cell;
use std::sync::Arc;

use super::databases::Databases;
use super::db::{self, Entry, Key, Store, Value};
use super::memory;

/// The eviction policies `maxmemory-policy` names, in the order Redis
/// lists them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Policy {
    VolatileLru,
    VolatileLfu,
    VolatileRandom,
    VolatileTtl,
    VolatileLrm,
    AllkeysLru,
    AllkeysLfu,
    AllkeysRandom,
    AllkeysLrm,
    #[default]
    NoEviction,
}

impl Policy {
    /// Every policy, in the order Redis lists them.
    pub const ALL: [Policy; 10] = [
        Policy::VolatileLru,
        Policy::VolatileLfu,
        Policy::VolatileRandom,
        Policy::VolatileTtl,
        Policy::VolatileLrm,
        Policy::AllkeysLru,
        Policy::AllkeysLfu,
        Policy::AllkeysRandom,
        Policy::AllkeysLrm,
        Policy::NoEviction,
    ];

    /// The names of [`Policy::ALL`], in order, as `CONFIG GET` shows them.
    pub const NAMES: [&'static str; 10] = [
        "volatile-lru",
        "volatile-lfu",
        "volatile-random",
        "volatile-ttl",
        "volatile-lrm",
        "allkeys-lru",
        "allkeys-lfu",
        "allkeys-random",
        "allkeys-lrm",
        "noeviction",
    ];

    /// Its name, as `CONFIG GET` shows it.
    #[must_use]
    pub fn name(self) -> &'static str {
        Self::NAMES[self as usize]
    }

    /// The policy named `name`, in any case, as Redis matches it.
    #[must_use]
    pub fn from_name(name: &[u8]) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|policy| policy.name().as_bytes().eq_ignore_ascii_case(name))
    }

    /// Whether it evicts any key, rather than only keys with an expiry.
    fn allkeys(self) -> bool {
        matches!(
            self,
            Policy::AllkeysLru | Policy::AllkeysLfu | Policy::AllkeysRandom | Policy::AllkeysLrm
        )
    }

    /// Whether keys count their reads, as Redis' `MAXMEMORY_FLAG_LFU`.
    #[must_use]
    pub fn is_lfu(self) -> bool {
        matches!(self, Policy::VolatileLfu | Policy::AllkeysLfu)
    }

    /// Whether keys keep the time of their last read, as Redis'
    /// `MAXMEMORY_FLAG_LRU`.
    fn is_lru(self) -> bool {
        matches!(self, Policy::VolatileLru | Policy::AllkeysLru)
    }

    /// Whether keys keep the time of their last write, not their last
    /// read, as Redis' `MAXMEMORY_FLAG_LRM`.
    fn is_lrm(self) -> bool {
        matches!(self, Policy::VolatileLrm | Policy::AllkeysLrm)
    }

    /// Whether it picks a random key rather than the best of a sample.
    fn is_random(self) -> bool {
        matches!(self, Policy::VolatileRandom | Policy::AllkeysRandom)
    }
}

/// What an RDB file saves of each key's clock, as Redis'
/// `rdbSaveKeyValuePair` does under the policy at the snapshot: how long
/// ago it was last read under an LRU policy, its access count under an LFU
/// one, and nothing under any other. It holds the clocks of the moment it
/// was taken, so a snapshot saved on another thread saves what they said
/// then.
#[derive(Clone, Copy, Debug, Default)]
pub(super) enum Usage {
    #[default]
    None,
    Idle {
        /// The [`Store::lru_clock`].
        lru_clock: u32,
    },
    Freq {
        /// The time in minutes an LFU key keeps (see `Store::lfu_minutes`).
        minutes: u32,
        /// `lfu-decay-time`.
        decay_time: u32,
    },
}

impl Usage {
    /// The seconds since a key whose clock is `lru` was last read, as
    /// Redis saves them in an `IDLE` opcode, if they are saved.
    pub(super) fn idle(self, lru: u32) -> Option<u64> {
        match self {
            Usage::Idle { lru_clock } => Some(idle_between(lru_clock, lru)),
            _ => None,
        }
    }

    /// The decayed access count of a key whose clock is `lru`, as Redis
    /// saves it in a `FREQ` opcode, if it is saved.
    pub(super) fn freq(self, lru: u32) -> Option<u8> {
        match self {
            Usage::Freq {
                minutes,
                decay_time,
            } => Some(lfu_decay(lru, minutes, decay_time)),
            _ => None,
        }
    }
}

/// How many seconds of the LRU clock passed from `then` to `now`, as
/// Redis' `estimateObjectIdleTime`, which allows for the clock wrapping.
fn idle_between(now: u32, then: u32) -> u64 {
    if now >= then {
        u64::from(now - then)
    } else {
        u64::from(now) + u64::from(Store::LRU_CLOCK_MAX - then)
    }
}

/// The count an LFU `lru` field holds, less one for each `decay_time`
/// minutes that passed from when its key was last read to `now`, in
/// minutes, as Redis' `LFUDecrAndReturn`.
fn lfu_decay(lru: u32, now: u32, decay_time: u32) -> u8 {
    let then = lru >> 8;
    let counter = u8::try_from(lru & 0xFF).unwrap_or(u8::MAX);
    let elapsed = if now >= then {
        now - then
    } else {
        0xFFFF - then + now
    };
    let periods = elapsed.checked_div(decay_time).unwrap_or(0);
    counter.saturating_sub(u8::try_from(periods).unwrap_or(u8::MAX))
}

/// A new key's access count under an LFU policy, so it is not evicted
/// before it has had the chance to be read (`LFU_INIT_VAL`).
const LFU_INIT_VAL: u8 = 5;

/// The keys the pool holds (`EVPOOL_SIZE`).
const POOL_SIZE: usize = 16;

/// How each key's clock is kept, which every database of a server shares.
pub(super) struct KeyClock {
    pub(super) policy: Cell<Policy>,
    /// `lfu-log-factor`: how much rarer each further count is.
    pub(super) lfu_log_factor: Cell<u32>,
    /// `lfu-decay-time`: the minutes after which a count drops by one, or 0
    /// for never.
    pub(super) lfu_decay_time: Cell<u32>,
    /// State of the generator the LFU counts are drawn with.
    rng: Cell<u64>,
}

impl Default for KeyClock {
    fn default() -> Self {
        use std::hash::BuildHasher;
        let seed = std::hash::RandomState::new().hash_one(0u8) | 1;
        Self {
            policy: Cell::default(),
            lfu_log_factor: Cell::new(10),
            lfu_decay_time: Cell::new(1),
            rng: Cell::new(seed),
        }
    }
}

impl KeyClock {
    /// A number from xorshift64*, for sampling and the LFU counts.
    pub(super) fn random(&self) -> u64 {
        let mut x = self.rng.get();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng.set(x);
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// A number in `[0, 1)`, as Redis' `rand()/RAND_MAX`.
    #[allow(clippy::cast_precision_loss)]
    fn unit(&self) -> f64 {
        (self.random() >> 11) as f64 / (1u64 << 53) as f64
    }
}

impl Store {
    fn clock(&self) -> &KeyClock {
        &self.shared.key_clock
    }

    /// The current time in minutes, in 16 bits, as an LFU key keeps the
    /// time it was last read (`LFUGetTimeInMinutes`).
    fn lfu_minutes(&self) -> u32 {
        // The LRU clock is refreshed with the seconds it is cut from.
        let _ = self.lru_clock();
        u32::try_from((self.shared.unix_secs.get() / 60) & 0xFFFF).unwrap_or(0)
    }

    /// The count an LFU `lru` field holds, less one for each
    /// `lfu-decay-time` that passed since its key was last read
    /// (`LFUDecrAndReturn`).
    fn lfu_decayed(&self, lru: u32) -> u8 {
        lfu_decay(lru, self.lfu_minutes(), self.clock().lfu_decay_time.get())
    }

    /// What a snapshot taken now saves of each key's clock (see
    /// [`Usage`]).
    pub(super) fn usage(&self) -> Usage {
        let policy = self.clock().policy.get();
        if policy.is_lru() {
            Usage::Idle {
                lru_clock: self.lru_clock(),
            }
        } else if policy.is_lfu() {
            Usage::Freq {
                minutes: self.lfu_minutes(),
                decay_time: self.clock().lfu_decay_time.get(),
            }
        } else {
            Usage::None
        }
    }

    /// How many seconds ago `entry` was last looked up, as Redis'
    /// `estimateObjectIdleTime`, which allows for the clock wrapping.
    pub(super) fn idle_seconds(&self, entry: &Entry) -> u64 {
        idle_between(self.lru_clock(), entry.lru())
    }

    /// Stamp a key restored or loaded with an idle time of `idle` seconds
    /// or an access count of `freq`, as Redis' `objectSetLRUOrLFU` does
    /// for `RESTORE` and `rdbLoad`, or as new if the policy keeps neither
    /// (see [`Store::set_lru_or_lfu`]).
    pub(super) fn stamp_loaded(&self, entry: &Entry, idle: Option<i64>, freq: Option<u8>) {
        if !self.set_lru_or_lfu(entry, freq, idle) {
            self.stamp_new(entry);
        }
    }

    /// An LFU `lru` field for a key read now that held `lru`: decayed, then
    /// counted up with a chance that falls as the count grows, as Redis'
    /// `updateLFU` with `LFULogIncr`.
    fn lfu_read(&self, lru: u32) -> u32 {
        let mut counter = self.lfu_decayed(lru);
        if counter < u8::MAX {
            let base = f64::from(counter.saturating_sub(LFU_INIT_VAL));
            let factor = f64::from(self.clock().lfu_log_factor.get());
            if self.clock().unit() < 1.0 / (base * factor + 1.0) {
                counter += 1;
            }
        }
        self.lfu_minutes() << 8 | u32::from(counter)
    }

    /// Record a lookup of `entry`, as Redis' `lookupKey` does: the time
    /// under an LRU policy, a read counted under an LFU one, and nothing
    /// under an LRM one, which records writes.
    pub(super) fn accessed(&self, entry: &Entry) {
        let policy = self.clock().policy.get();
        if policy.is_lfu() {
            entry.touch(self.lfu_read(entry.lru()));
        } else if !policy.is_lrm() {
            entry.touch(self.lru_clock());
        }
    }

    /// Stamp a new key's clock, as Redis' `initObjectLRUOrLFU`: now, or a
    /// first count under an LFU policy.
    pub(super) fn stamp_new(&self, entry: &Entry) {
        if self.clock().policy.get().is_lfu() {
            entry.touch(self.lfu_minutes() << 8 | u32::from(LFU_INIT_VAL));
        } else {
            entry.touch(self.lru_clock());
        }
    }

    /// Stamp `entry`, about to replace the value at a key the write has
    /// already looked up, as Redis' `dbSetValue` does: it keeps the old
    /// clock as it is, so under an LFU policy the count carries over and
    /// the lookup was the one access. `old_lru` gives the clock of the key
    /// replaced, if any. It is read only under an LFU policy, to spare
    /// other writes a lookup: under any other, the lookup has just set the
    /// clock to now, or an LRM policy sets it once the write is done.
    pub(super) fn stamp_replacing(&self, entry: &Entry, old_lru: impl FnOnce() -> Option<u32>) {
        if self.clock().policy.get().is_lfu() {
            if let Some(lru) = old_lru() {
                entry.touch(lru);
                return;
            }
        }
        self.stamp_new(entry);
    }

    /// Record a write to `key` under an LRM policy, as Redis'
    /// `keyModified` does.
    pub(super) fn modified(&self, key: &[u8]) {
        if self.clock().policy.get().is_lrm() {
            if let Some(entry) = self.entries.borrow().get(key) {
                entry.touch(self.lru_clock());
            }
        }
    }

    /// Set the clock a key restored or loaded with an `IDLETIME` or `FREQ`
    /// keeps, as Redis' `objectSetLRUOrLFU`: a frequency counts only under
    /// an LFU policy, an idle time only under another. Returns whether
    /// either was set.
    pub(super) fn set_lru_or_lfu(
        &self,
        entry: &Entry,
        freq: Option<u8>,
        idle: Option<i64>,
    ) -> bool {
        if self.clock().policy.get().is_lfu() {
            if let Some(freq) = freq {
                entry.touch(self.lfu_minutes() << 8 | u32::from(freq));
                return true;
            }
        } else if let Some(idle) = idle {
            // An access before the clock last wrapped is stored past
            // `LRU_CLOCK_MAX`'s wrap, as Redis does, and its 24-bit field
            // keeps the low bits of anything further back.
            let mut at = i64::from(self.lru_clock()) - idle;
            if at < 0 {
                at += i64::from(Store::LRU_CLOCK_MAX);
            }
            entry.touch(u32::try_from(at.rem_euclid(1 << 24)).unwrap_or(0));
            return true;
        }
        false
    }

    /// `OBJECT FREQ`: the decayed access count of `key`, `None` if it is
    /// absent or has expired, or `Err(())` if no LFU policy is set, so no
    /// count is kept. Not an access.
    ///
    /// # Errors
    ///
    /// `Err(())` when the policy is not an LFU one.
    #[allow(clippy::result_unit_err)]
    pub fn object_freq(&self, key: &[u8]) -> Result<Option<u8>, ()> {
        let Some(entry) = self.live_untouched(key) else {
            return Ok(None);
        };
        if !self.clock().policy.get().is_lfu() {
            return Err(());
        }
        Ok(Some(self.lfu_decayed(entry.lru())))
    }

    /// Whether an LFU policy is set, under which `OBJECT IDLETIME` is
    /// refused, as keys keep no idle time.
    #[must_use]
    pub fn lfu_policy(&self) -> bool {
        self.clock().policy.get().is_lfu()
    }

    /// How good a candidate for eviction `entry` is under `policy`: the
    /// higher the better, as Redis' pool scores its idle time, inverse
    /// frequency or nearness of expiry.
    fn eviction_score(&self, policy: Policy, entry: &Entry) -> u64 {
        if policy.is_lfu() {
            255 - u64::from(self.lfu_decayed(entry.lru()))
        } else if policy == Policy::VolatileTtl {
            u64::MAX - entry.expiry.map_or(u64::MAX, std::num::NonZeroU64::get)
        } else {
            self.idle_seconds(entry) * 1000
        }
    }

    /// Remove `key` as evicted, as Redis' `deleteEvictedKeyAndPropagate`:
    /// its watchers see it gone and an element popped from it for a waiter
    /// stays popped. Its value is freed now, or in the background if
    /// `lazy` and large. `None` if it is absent. The caller propagates its
    /// deletion.
    pub fn evict(&self, key: &[u8], lazy: bool) -> Option<EvictedKey> {
        let entry = self.entries.borrow_mut().remove(key)?;
        self.changes.set(self.changes.get() + 1);
        self.list_replaced(key);
        self.touch_watchers(key, true);
        self.shared
            .notifier
            .invalidate(super::notify::Invalidation::Dropped(key));
        // A value another key shares, as `COPY` leaves it, frees nothing,
        // nor does one a snapshot holds until the snapshot is done. Only
        // the latter is kept track of: the former stays in the keyspace.
        let shared = is_shared(&entry.value);
        let held = shared && db::snapshots_alive();
        // Measuring a value walks it, so only one that the allocator will
        // not see freed at once is measured.
        let size = if (lazy && !shared) || held {
            memory::entry_size(key, &entry, 5)
        } else {
            0
        };
        if lazy {
            self.free_value(entry.value);
        } else {
            drop(entry);
        }
        Some(EvictedKey { size, held })
    }

    /// Walk from a random place the keys `policy` may evict: every key,
    /// or the index of those with an expiry, until `visit` returns false.
    /// A key the index still holds after it lost its expiry is passed
    /// with `None`, and dropped from the index.
    fn walk_candidates(&self, policy: Policy, mut visit: impl FnMut(&Key, Option<&Entry>) -> bool) {
        let random = self.clock().random();
        if policy.allkeys() {
            let entries = self.entries.borrow();
            entries.walk_from(random, |key, entry| visit(key, Some(entry)));
        } else {
            let mut entries = self.entries.borrow_mut();
            entries.walk_volatile_from(random, visit);
        }
    }

    /// Whether `policy` has no key to take here.
    fn without_candidates(&self, policy: Policy) -> bool {
        let entries = self.entries.borrow();
        entries.len() == 0 || (!policy.allkeys() && entries.volatile_len() == 0)
    }

    /// Visit up to `samples` keys that `policy` may evict from a random
    /// place, as Redis' `evictionPoolPopulate` samples them, adding each to
    /// `pool` if it beats one there. Blessed keys are passed over and do
    /// not count toward `samples`, as in Redis 8.12, so a run of them does
    /// not keep the walk from the keys after it. The walk stops after `cap`
    /// keys, as Redis' `dictGetSomeKeys` gives up on a sparse table.
    fn sample_into(
        &self,
        policy: Policy,
        samples: usize,
        cap: usize,
        pool: &mut EvictionPool,
    ) -> Sampled {
        let mut seen = Sampled::default();
        self.walk_candidates(policy, |key, entry| {
            seen.visited += 1;
            if let Some(entry) = entry {
                seen.keys += 1;
                if !entry.no_evict {
                    seen.candidates += 1;
                    pool.insert(self.eviction_score(policy, entry), key, self.index());
                }
            }
            seen.candidates < samples && seen.visited < cap
        });
        seen
    }

    /// A key at random that `policy` may evict, passing over blessed keys,
    /// as Redis 8.12 tries a few random keys to skip them, and walking at
    /// most `cap` keys.
    fn random_victim(&self, policy: Policy, cap: usize) -> (Sampled, Option<Key>) {
        let mut seen = Sampled::default();
        let mut found = None;
        self.walk_candidates(policy, |key, entry| {
            seen.visited += 1;
            if let Some(entry) = entry {
                seen.keys += 1;
                if !entry.no_evict {
                    seen.candidates += 1;
                    found = Some(key.clone());
                }
            }
            found.is_none() && seen.visited < cap
        });
        (seen, found)
    }

    /// Whether `key` is still one `policy` may evict. A key pooled before
    /// it was blessed is not, as in Redis 8.12.
    fn evictable(&self, policy: Policy, key: &[u8]) -> bool {
        self.entries
            .borrow()
            .get(key)
            .is_some_and(|entry| (policy.allkeys() || entry.expiry.is_some()) && !entry.no_evict)
    }
}

/// What a sampling walk saw.
#[derive(Clone, Copy, Default)]
struct Sampled {
    /// Places walked, including keys the index of keys with an expiry
    /// still held after they lost it.
    visited: usize,
    /// Keys `policy` may evict but for their NO-EVICT flag.
    keys: usize,
    /// Those of them without the flag.
    candidates: usize,
}

impl std::ops::AddAssign for Sampled {
    fn add_assign(&mut self, other: Sampled) {
        self.visited += other.visited;
        self.keys += other.keys;
        self.candidates += other.candidates;
    }
}

/// The key eviction picks (see [`Databases::pick_victim`]).
#[derive(Debug, PartialEq, Eq)]
pub enum Victim {
    /// The key, and its database.
    Key(usize, Key),
    /// No key to evict: the policy evicts none, or found none it may.
    None,
    /// Every key the policy may evict that sampling found was blessed,
    /// round after round, as Redis' `blessed_blocked`.
    Blessed,
}

/// What evicting a key freed.
pub struct EvictedKey {
    /// The bytes `MEMORY USAGE` counts for it if it is freed in the
    /// background or held by a snapshot, so the allocator does not see it
    /// freed now; else 0, and what the allocator saw freed is all it freed.
    pub size: usize,
    /// Whether a snapshot being written may still hold its value, so it is
    /// not freed until the snapshot is done.
    pub held: bool,
}

/// Whether something besides the key holds `value`: a snapshot, or
/// another key that `COPY` made.
fn is_shared(value: &Value) -> bool {
    match value {
        Value::String(v) => Arc::strong_count(v) > 1,
        Value::Stream(v) => Arc::strong_count(v) > 1,
        Value::List(v) => Arc::strong_count(v) > 1,
        Value::SortedSet(v) => Arc::strong_count(v) > 1,
    }
}

/// How many keys a sampling walk visits for each key it is to sample
/// before it gives up on a database, as Redis' `dictGetSomeKeys` takes ten
/// steps for each key asked for.
const WALK_PER_SAMPLE: usize = 10;

/// Rounds of sampling that found only blessed keys before eviction gives
/// up, as Redis' `EVICTION_MAX_BLESSED_ONLY_ROUNDS`.
const EVICTION_MAX_BLESSED_ONLY_ROUNDS: usize = 8;

/// A key the pool holds, with its score.
struct Candidate {
    score: u64,
    key: Key,
    db: usize,
}

/// The best candidates for eviction found so far, kept across evictions
/// as Redis keeps its `EvictionPoolLRU`, ordered from the worst to the
/// best. A key may be gone by the time it is picked; it is skipped then.
#[derive(Default)]
pub struct EvictionPool {
    slots: [Option<Candidate>; POOL_SIZE],
    /// The database a random policy tries first next.
    next_db: usize,
}

impl EvictionPool {
    /// Add `key` with `score` in its place, as Redis'
    /// `evictionPoolPopulate` does: into a free slot, or over the worst
    /// candidate if it beats it.
    fn insert(&mut self, score: u64, key: &Key, db: usize) {
        let slots = &mut self.slots;
        // The first slot that is free or holds a better candidate.
        let mut k = slots
            .iter()
            .position(|slot| slot.as_ref().is_none_or(|c| c.score >= score))
            .unwrap_or(POOL_SIZE);
        if k == 0 && slots[POOL_SIZE - 1].is_some() {
            return;
        }
        if k < POOL_SIZE && slots[k].is_none() {
            // A free slot, in order.
        } else if slots[POOL_SIZE - 1].is_none() {
            // Room on the right: shift the better ones up.
            slots[k..].rotate_right(1);
        } else {
            // Full: drop the worst, shifting the worse ones down.
            k -= 1;
            slots[..=k].rotate_left(1);
        }
        slots[k] = Some(Candidate {
            score,
            key: key.clone(),
            db,
        });
    }

    /// Empty the pool, as when the policy changes.
    pub fn clear(&mut self) {
        self.slots = Default::default();
    }
}

impl Databases {
    /// The policy keys are kept and evicted by.
    #[must_use]
    pub fn policy(&self) -> Policy {
        self.shared.key_clock.policy.get()
    }

    pub fn set_policy(&self, policy: Policy) {
        self.shared.key_clock.policy.set(policy);
    }

    #[must_use]
    pub fn lfu_log_factor(&self) -> u32 {
        self.shared.key_clock.lfu_log_factor.get()
    }

    pub fn set_lfu_log_factor(&self, factor: u32) {
        self.shared.key_clock.lfu_log_factor.set(factor);
    }

    #[must_use]
    pub fn lfu_decay_time(&self) -> u32 {
        self.shared.key_clock.lfu_decay_time.get()
    }

    pub fn set_lfu_decay_time(&self, minutes: u32) {
        self.shared.key_clock.lfu_decay_time.set(minutes);
    }

    /// How many values the background has yet to free.
    #[must_use]
    pub fn lazy_free_pending(&self) -> usize {
        self.shared.lazy_free.pending()
    }

    /// The next key to evict under the current policy, sampling
    /// `samples` keys from each database, and its database, as Redis'
    /// `performEvictions` picks it. Blessed keys are never picked: after
    /// [`EVICTION_MAX_BLESSED_ONLY_ROUNDS`] rounds that found only blessed
    /// keys, it gives up with [`Victim::Blessed`].
    pub fn pick_victim(&self, pool: &mut EvictionPool, samples: usize) -> Victim {
        let policy = self.policy();
        if policy == Policy::NoEviction {
            return Victim::None;
        }
        let cap = samples.saturating_mul(WALK_PER_SAMPLE);
        let mut blessed_only_rounds = 0;
        loop {
            let (seen, picked) = if policy.is_random() {
                self.random_victim(policy, pool, cap)
            } else {
                self.pooled_victim(policy, pool, samples, cap)
            };
            if let Some((db, key)) = picked {
                return Victim::Key(db, key);
            }
            if seen.visited == 0 {
                return Victim::None;
            }
            // Only keys that lost their expiry, which the walk dropped from
            // the index: walk again, as there are fewer of them now.
            if seen.keys == 0 {
                continue;
            }
            if seen.candidates == 0 {
                blessed_only_rounds += 1;
                if blessed_only_rounds >= EVICTION_MAX_BLESSED_ONLY_ROUNDS {
                    return Victim::Blessed;
                }
            } else {
                blessed_only_rounds = 0;
            }
        }
    }

    /// One round of a pooled policy: sample each database into `pool`,
    /// then take the best candidate still there.
    fn pooled_victim(
        &self,
        policy: Policy,
        pool: &mut EvictionPool,
        samples: usize,
        cap: usize,
    ) -> (Sampled, Option<(usize, Key)>) {
        let mut seen = Sampled::default();
        for db in self.iter() {
            if !db.without_candidates(policy) {
                seen += db.sample_into(policy, samples, cap, pool);
            }
        }
        // From the best candidate to the worst, the first still there.
        for k in (0..POOL_SIZE).rev() {
            let Some(candidate) = pool.slots[k].take() else {
                continue;
            };
            if self.db(candidate.db).evictable(policy, &candidate.key) {
                return (seen, Some((candidate.db, candidate.key)));
            }
        }
        (seen, None)
    }

    /// One round of a random policy: a random key, trying each database in
    /// turn from the one after the last tried, as Redis' `next_db` does,
    /// walking at most `cap` keys of each.
    fn random_victim(
        &self,
        policy: Policy,
        pool: &mut EvictionPool,
        cap: usize,
    ) -> (Sampled, Option<(usize, Key)>) {
        let mut seen = Sampled::default();
        for _ in 0..self.len() {
            pool.next_db = (pool.next_db + 1) % self.len();
            let index = pool.next_db;
            let db = self.db(index);
            if db.without_candidates(policy) {
                continue;
            }
            let (db_seen, found) = db.random_victim(policy, cap);
            seen += db_seen;
            if let Some(key) = found {
                return (seen, Some((index, key)));
            }
        }
        (seen, None)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    use super::*;

    fn key_of(victim: Victim) -> Key {
        match victim {
            Victim::Key(_, key) => key,
            other => panic!("no key picked: {other:?}"),
        }
    }

    fn set(dbs: &Databases, db: usize, key: &[u8], ttl: Option<u64>) {
        let expiry = ttl.map(|secs| SystemTime::now() + Duration::from_secs(secs));
        dbs.db(db).set(key, Arc::from(&b"v"[..]), expiry);
    }

    /// Evict until nothing is left, returning the keys in the order taken.
    fn evict_all(dbs: &Databases, samples: usize) -> Vec<String> {
        let mut pool = EvictionPool::default();
        let mut order = Vec::new();
        while let Victim::Key(db, key) = dbs.pick_victim(&mut pool, samples) {
            dbs.db(db).evict(&key, false).unwrap();
            order.push(String::from_utf8(key.into()).unwrap());
        }
        order
    }

    #[test]
    fn names_round_trip_without_regard_to_case() {
        for (n, policy) in Policy::ALL.into_iter().enumerate() {
            assert_eq!(policy as usize, n);
            let upper = policy.name().to_ascii_uppercase();
            assert_eq!(Policy::from_name(upper.as_bytes()), Some(policy));
        }
        assert_eq!(Policy::from_name(b"lru"), None);
        assert_eq!(Policy::default(), Policy::NoEviction);
    }

    #[test]
    fn noeviction_picks_nothing() {
        let dbs = Databases::new(1);
        set(&dbs, 0, b"a", None);
        assert_eq!(
            dbs.pick_victim(&mut EvictionPool::default(), 5),
            Victim::None
        );
    }

    /// A volatile policy evicts only keys with an expiry, in any database,
    /// and stops once none is left.
    #[test]
    fn volatile_policies_take_only_keys_with_an_expiry() {
        for policy in [
            Policy::VolatileLru,
            Policy::VolatileLfu,
            Policy::VolatileRandom,
            Policy::VolatileTtl,
            Policy::VolatileLrm,
        ] {
            let dbs = Databases::new(3);
            dbs.set_policy(policy);
            // So few keys have an expiry that a walk that gives up after a
            // few keys mostly finds none, and the full walk must.
            for n in 0..2000 {
                set(&dbs, n % 3, format!("keep:{n}").as_bytes(), None);
            }
            for n in 0..10 {
                set(&dbs, 2, format!("ttl:{n}").as_bytes(), Some(100));
            }
            let mut evicted = evict_all(&dbs, 5);
            evicted.sort();
            let expected: Vec<String> = (0..10).map(|n| format!("ttl:{n}")).collect();
            let mut expected = expected;
            expected.sort();
            assert_eq!(evicted, expected, "{policy:?}");
            assert_eq!(dbs.iter().map(Store::db_size).sum::<usize>(), 2000);
        }
    }

    /// A value a snapshot still holds is not freed by its eviction, so it
    /// counts as measured and is kept track of while the snapshot lives.
    #[test]
    fn a_value_a_snapshot_holds_is_kept_track_of() {
        let dbs = Databases::new(1);
        let store = dbs.db(0);
        store.set(b"k", Arc::from(vec![b'v'; 1000]), None);
        let snapshot = dbs.snapshot();
        assert!(db::snapshots_alive());
        let evicted = store.evict(b"k", false).unwrap();
        assert!(evicted.size > 1000);
        assert!(evicted.held);
        drop(snapshot);
    }

    #[test]
    fn allkeys_policies_take_every_key() {
        for policy in [
            Policy::AllkeysLru,
            Policy::AllkeysLfu,
            Policy::AllkeysRandom,
            Policy::AllkeysLrm,
        ] {
            let dbs = Databases::new(2);
            dbs.set_policy(policy);
            for n in 0..300 {
                set(
                    &dbs,
                    n % 2,
                    format!("k:{n}").as_bytes(),
                    (n % 3 == 0).then_some(100),
                );
            }
            assert_eq!(evict_all(&dbs, 5).len(), 300, "{policy:?}");
        }
    }

    /// With every key sampled, the pool picks exactly by its score: the
    /// longest idle, the least read, the soonest to expire.
    #[test]
    fn pooled_policies_pick_the_best_candidate() {
        let dbs = Databases::new(1);
        let store = dbs.db(0);
        dbs.set_policy(Policy::AllkeysLru);
        for n in 0..10u32 {
            set(
                &dbs,
                0,
                format!("k{n}").as_bytes(),
                Some(100 + u64::from(n)),
            );
            let lru = store.lru_clock().wrapping_sub(n * 10) & Store::LRU_CLOCK_MAX;
            store.entries.borrow()[format!("k{n}").as_bytes()].touch(lru);
        }
        let mut pool = EvictionPool::default();
        assert_eq!(key_of(dbs.pick_victim(&mut pool, 64)), "k9");

        dbs.set_policy(Policy::VolatileTtl);
        pool.clear();
        assert_eq!(key_of(dbs.pick_victim(&mut pool, 64)), "k0");

        dbs.set_policy(Policy::AllkeysLfu);
        pool.clear();
        let minutes = store.lfu_minutes();
        for n in 0..10u32 {
            store.entries.borrow()[format!("k{n}").as_bytes()].touch(minutes << 8 | (50 - n));
        }
        assert_eq!(key_of(dbs.pick_victim(&mut pool, 64)), "k9");
    }

    /// Under an LFU policy a new key starts at 5, reads count it up, and
    /// a count decays by one for each `lfu-decay-time` without a read.
    #[test]
    fn lfu_counts_reads_and_decays() {
        let dbs = Databases::new(1);
        let store = dbs.db(0);
        dbs.set_policy(Policy::AllkeysLfu);
        set(&dbs, 0, b"k", None);
        assert_eq!(store.object_freq(b"k"), Ok(Some(5)));
        // With a factor of 0 every read counts.
        dbs.set_lfu_log_factor(0);
        for _ in 0..10 {
            assert!(store.with_string(b"k", |v| v.is_some()).unwrap());
        }
        assert_eq!(store.object_freq(b"k"), Ok(Some(15)));
        // Three minutes ago, at the default decay of a minute.
        let minutes = store.lfu_minutes();
        let then = (minutes + 0x1_0000 - 3) & 0xFFFF;
        store.entries.borrow()[b"k"].touch(then << 8 | 15);
        assert_eq!(store.object_freq(b"k"), Ok(Some(12)));
        dbs.set_lfu_decay_time(0);
        assert_eq!(store.object_freq(b"k"), Ok(Some(15)));
        // Another policy keeps no count.
        dbs.set_policy(Policy::AllkeysLru);
        assert_eq!(store.object_freq(b"k"), Err(()));
        assert_eq!(store.object_freq(b"missing"), Ok(None));
    }

    /// Under an LRM policy a read leaves the clock alone and a write sets
    /// it.
    #[test]
    fn lrm_counts_writes_not_reads() {
        let dbs = Databases::new(1);
        let store = dbs.db(0);
        dbs.set_policy(Policy::AllkeysLrm);
        store.rpush(b"l", &["a"]).unwrap();
        let earlier = store.lru_clock().wrapping_sub(50) & Store::LRU_CLOCK_MAX;
        store.entries.borrow()[b"l"].touch(earlier);
        assert_eq!(store.lrange(b"l", 0, -1).unwrap().len(), 1);
        assert_eq!(store.object_idletime(b"l"), Some(50));
        store.rpush(b"l", &["b"]).unwrap();
        assert_eq!(store.object_idletime(b"l"), Some(0));
    }

    /// A volatile policy samples the index of keys with an expiry, and
    /// skips and drops a key the index still holds after it lost its
    /// expiry.
    #[test]
    fn volatile_policies_skip_a_key_that_lost_its_expiry() {
        for policy in [Policy::VolatileLru, Policy::VolatileRandom] {
            let dbs = Databases::new(1);
            dbs.set_policy(policy);
            set(&dbs, 0, b"a", None);
            let mut pool = EvictionPool::default();
            assert_eq!(dbs.pick_victim(&mut pool, 5), Victim::None);
            set(&dbs, 0, b"b", Some(100));
            assert_eq!(key_of(dbs.pick_victim(&mut pool, 5)), "b");
            assert!(dbs.db(0).persist(b"b"));
            assert_eq!(dbs.db(0).entries.borrow().volatile_len(), 1);
            assert_eq!(dbs.pick_victim(&mut pool, 5), Victim::None, "{policy:?}");
            // The walk dropped it, so the next finds the index empty.
            assert_eq!(dbs.db(0).entries.borrow().volatile_len(), 0);
        }
    }

    /// Blessed keys are never picked, and a keyspace of them alone gives
    /// up with `Blessed`, under every policy that evicts.
    #[test]
    fn blessed_keys_are_never_picked() {
        for policy in Policy::ALL.into_iter().filter(|&p| p != Policy::NoEviction) {
            let dbs = Databases::new(2);
            dbs.set_policy(policy);
            for n in 0..50 {
                set(&dbs, n % 2, format!("b{n}").as_bytes(), Some(100));
                assert_eq!(
                    dbs.db(n % 2).bless(format!("b{n}").as_bytes(), true),
                    Some(true)
                );
            }
            set(&dbs, 1, b"plain", Some(100));
            assert_eq!(evict_all(&dbs, 5), ["plain"], "{policy:?}");
            assert_eq!(
                dbs.pick_victim(&mut EvictionPool::default(), 5),
                Victim::Blessed,
                "{policy:?}"
            );
            assert_eq!(dbs.blessed_keys(), 50);
        }
    }

    /// A key pooled before it was blessed is passed over when picked.
    #[test]
    fn a_key_blessed_after_it_was_pooled_is_not_picked() {
        let dbs = Databases::new(1);
        dbs.set_policy(Policy::AllkeysLru);
        let store = dbs.db(0);
        for n in 0..40 {
            set(&dbs, 0, format!("k{n}").as_bytes(), None);
        }
        let mut pool = EvictionPool::default();
        let first = key_of(dbs.pick_victim(&mut pool, 3));
        assert!(pool.slots.iter().flatten().count() > 0);
        let pooled: Vec<Key> = pool.slots.iter().flatten().map(|c| c.key.clone()).collect();
        for key in &pooled {
            store.bless(key, true);
        }
        // Picked, not evicted, so blessed too to keep it from a second pick.
        store.bless(&first, true);
        let next = key_of(dbs.pick_victim(&mut pool, 3));
        assert!(!pooled.contains(&next), "{next:?} was blessed");
        assert_ne!(next, first);
    }

    /// The pool keeps the best candidates in order, dropping the worst
    /// once full.
    #[test]
    fn the_pool_keeps_the_best_in_order() {
        let mut pool = EvictionPool::default();
        for score in [
            5u64, 1, 9, 3, 7, 20, 0, 15, 11, 2, 8, 6, 4, 13, 12, 10, 14, 30,
        ] {
            pool.insert(score, &Key::from(score.to_string()), 0);
        }
        let scores: Vec<u64> = pool.slots.iter().flatten().map(|c| c.score).collect();
        assert_eq!(
            scores,
            [2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 20, 30]
        );
        // One worse than all is not taken.
        pool.insert(1, &Key::from("worse"), 0);
        assert_eq!(pool.slots[0].as_ref().unwrap().score, 2);
    }
}
