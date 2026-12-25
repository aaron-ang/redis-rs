//! The keys a writable replica's own clients gave an expiry, which the
//! replica expires itself, as Redis' `slaveKeysWithExpire` and
//! `expireSlaveKeys`. A replica otherwise leaves expiry to its leader's
//! `DEL`s, but the leader knows nothing of these keys.

use std::cell::{Cell, RefCell};
use std::time::Instant;

use super::databases::Databases;
use super::db::{Key, Store};
use super::shard_map::ShardMap;

/// The databases Redis tracks a key name in: one bit each, so a key in a
/// database past the 64th is not tracked, as in Redis.
const TRACKED_DBS: usize = 64;

/// A pass ends once more than this many keys, counted once per database
/// that holds them, were found not yet expired, as in Redis.
const NOT_EXPIRED_LIMIT: usize = 3;

/// How many keys a pass checks between looks at the clock, as in Redis.
const KEYS_PER_CLOCK_CHECK: usize = 64;

/// How long a pass may take before it ends at a look at the clock, as in
/// Redis.
const PASS_LIMIT_MS: u128 = 1;

/// Each key name a write gave an expiry while [`ReplicaKeys::tracking`],
/// with a bit for each database it was given one in.
#[derive(Default)]
pub(super) struct ReplicaKeys {
    /// Whether a writable replica's client runs a write now, so a key
    /// given an expiry is tracked, as Redis' `setExpire` tracks one for a
    /// client other than its master on a writable replica.
    tracking: Cell<bool>,
    keys: RefCell<ShardMap<Key, u64>>,
}

impl Store {
    /// Note that a write gave `key` an expiry, as Redis' `setExpire` does:
    /// tracked if a writable replica's client wrote it.
    pub(super) fn expiry_given(&self, key: &[u8]) {
        let replica = &self.shared.replica_keys;
        if !replica.tracking.get() || self.index() >= TRACKED_DBS {
            return;
        }
        let bit = 1u64 << self.index();
        let mut keys = replica.keys.borrow_mut();
        let (dbs, _) = keys.get_or_insert_with(key, || 0);
        *dbs |= bit;
    }

    /// The expiry of `key`, in Unix milliseconds, whether or not it has
    /// passed, as Redis' `dbFindExpires` finds it: `None` if the key is
    /// absent or has none.
    fn expiry_at(&self, key: &[u8]) -> Option<u64> {
        let entries = self.entries.borrow();
        entries.get(key)?.expiry.map(std::num::NonZeroU64::get)
    }
}

impl Databases {
    /// Track the keys writes give an expiry, while a writable replica's
    /// client writes, or stop, and return whether it was.
    #[allow(clippy::must_use_candidate)]
    pub fn track_replica_keys(&self, on: bool) -> bool {
        self.shared.replica_keys.tracking.replace(on)
    }

    /// How many key names are tracked, as Redis'
    /// `slave_expires_tracked_keys`.
    #[must_use]
    pub fn replica_keys_tracked(&self) -> usize {
        self.shared.replica_keys.keys.borrow().len()
    }

    /// Forget every tracked key, as Redis' `flushSlaveKeysWithExpireList`
    /// does when all the data is replaced: keys of the same names that
    /// come from the leader are its to expire.
    pub(super) fn forget_replica_keys(&self) {
        *self.shared.replica_keys.keys.borrow_mut() = ShardMap::default();
    }

    /// Drop the tracked keys that have expired, at Unix milliseconds
    /// `now`, as Redis' `expireSlaveKeys`, calling `on_expired` with the
    /// database and name of each, and return how many it dropped. It
    /// checks keys at random until more than a few were not yet expired,
    /// or its time is up. A key is tracked for as long as one of its
    /// databases holds it with an expiry.
    pub fn expire_replica_keys(&self, now: u64, mut on_expired: impl FnMut(usize, &[u8])) -> usize {
        let replica = &self.shared.replica_keys;
        let start = Instant::now();
        let (mut checked, mut not_expired, mut dropped) = (0, 0, 0);
        loop {
            let random = self.shared.key_clock.random();
            let mut picked = None;
            replica.keys.borrow().walk_from(random, |key, &dbs| {
                picked = Some((key.clone(), dbs));
                false
            });
            let Some((key, mut dbs)) = picked else {
                break;
            };
            let mut kept = 0u64;
            let mut index = 0;
            while dbs != 0 && index < self.len() {
                if dbs & 1 != 0 {
                    match self.db(index).expiry_at(&key) {
                        Some(expiry) if now >= expiry => {
                            self.db(index).drop_expired(&key);
                            on_expired(index, &key);
                            dropped += 1;
                        }
                        Some(_) => {
                            not_expired += 1;
                            kept |= 1 << index;
                        }
                        None => {}
                    }
                }
                dbs >>= 1;
                index += 1;
            }
            {
                let mut keys = replica.keys.borrow_mut();
                if kept == 0 {
                    keys.remove(&key);
                } else if let Some(dbs) = keys.get_mut(&key) {
                    *dbs = kept;
                }
            }
            checked += 1;
            if not_expired > NOT_EXPIRED_LIMIT
                || (checked % KEYS_PER_CLOCK_CHECK == 0
                    && start.elapsed().as_millis() > PASS_LIMIT_MS)
                || replica.keys.borrow().len() == 0
            {
                break;
            }
        }
        dropped
    }
}

#[cfg(test)]
mod tests {
    use crate::data::idmp;

    use super::*;

    /// Unix milliseconds `ms` from now.
    fn in_ms(ms: i64) -> i64 {
        i64::try_from(idmp::now_ms()).unwrap() + ms
    }

    #[test]
    fn only_expiries_given_while_tracking_are_tracked() {
        let dbs = Databases::new(2);
        dbs.db(0).set(b"before", b"v".as_slice().into(), None);
        dbs.db(0).expire_at(b"before", in_ms(60_000));
        assert_eq!(dbs.replica_keys_tracked(), 0);
        assert!(!dbs.track_replica_keys(true));
        dbs.db(0).set(b"k", b"v".as_slice().into(), None);
        assert_eq!(dbs.replica_keys_tracked(), 0, "no expiry given");
        dbs.db(0).expire_at(b"k", in_ms(60_000));
        dbs.db(1).set(b"k", b"v".as_slice().into(), None);
        dbs.db(1).expire_at(b"k", in_ms(60_000));
        assert!(dbs.track_replica_keys(false));
        assert_eq!(dbs.replica_keys_tracked(), 1, "one entry per name");
        dbs.forget_replica_keys();
        assert_eq!(dbs.replica_keys_tracked(), 0);
    }

    #[test]
    fn expired_keys_are_dropped_and_the_rest_kept_per_database() {
        let dbs = Databases::new(3);
        dbs.track_replica_keys(true);
        for index in 0..3 {
            dbs.db(index).set(b"k", b"v".as_slice().into(), None);
        }
        dbs.db(0).expire_at(b"k", in_ms(-10));
        dbs.db(1).expire_at(b"k", in_ms(60_000));
        dbs.db(2).expire_at(b"k", in_ms(-10));
        dbs.track_replica_keys(false);

        let mut dropped = Vec::new();
        let count = dbs.expire_replica_keys(idmp::now_ms(), |db, key| {
            dropped.push((db, key.to_vec()));
        });
        dropped.sort();
        assert_eq!(count, 2);
        assert_eq!(dropped, [(0, b"k".to_vec()), (2, b"k".to_vec())]);
        assert_eq!(
            (
                dbs.db(0).db_size(),
                dbs.db(1).db_size(),
                dbs.db(2).db_size()
            ),
            (0, 1, 0)
        );
        // Only database 1's `k` is left to track.
        assert_eq!(dbs.replica_keys_tracked(), 1);
        let entry = dbs
            .shared
            .replica_keys
            .keys
            .borrow()
            .get(b"k".as_slice())
            .copied();
        assert_eq!(entry, Some(0b010));
    }
}
