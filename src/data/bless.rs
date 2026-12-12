//! `BLESS`: keys protected from eviction, as Redis 8.12's `bless.c` keeps
//! them. Each entry holds the flag, and each database's [`Keyspace`]
//! indexes the keys that have it.
//!
//! [`Keyspace`]: super::db::Keyspace

use super::databases::Databases;
use super::db::{Key, Store};
use super::notify::Classes;

impl Store {
    /// `BLESS SET key NO-EVICT`, or with `no_evict` false `BLESS CLEAR`:
    /// set or clear the flag, as Redis' `blessGenericCommand`. The key is
    /// looked up for a write, so an expired one is dropped and a live one
    /// counts as accessed. Returns whether the flag changed, or `None` if
    /// there is no such key. A change touches the key's watchers, sends
    /// the generic keyspace event `bless` or `unbless`, and counts as one
    /// change to the keyspace.
    pub fn bless(&self, key: &[u8], no_evict: bool) -> Option<bool> {
        drop(self.live(key)?);
        let changed = self.entries.borrow_mut().set_no_evict(key, no_evict)?;
        if changed {
            self.notify_watchers(key);
            let event = if no_evict { "bless" } else { "unbless" };
            self.notify(Classes::GENERIC, event, key);
            self.dirtied(1);
        }
        Some(changed)
    }

    /// `BLESS GET key`: whether the key has the NO-EVICT flag, or `None` if
    /// there is no such key. Not counted as an access, as Redis looks it
    /// up with `LOOKUP_NOTOUCH`.
    #[must_use]
    pub fn blessed(&self, key: &[u8]) -> Option<bool> {
        self.live_untouched(key).map(|entry| entry.no_evict)
    }

    /// `BLESS SCAN cursor NO-EVICT [COUNT count]`: visit the keys with the
    /// flag from `cursor` on, until about `count` were looked at, and
    /// return the next cursor with those that have not expired. As Redis'
    /// `blessScanCommand`, an expired key is skipped, not dropped.
    #[must_use]
    pub fn scan_blessed(&self, cursor: u64, count: usize) -> (u64, Vec<Key>) {
        let mut keys = Vec::new();
        // As Redis, which walks at most ten buckets per key asked for.
        let shards = count.saturating_mul(10).saturating_add(1);
        let next = self
            .entries
            .borrow()
            .scan_blessed(cursor, count, shards, |key, entry| {
                if !self.expired(entry) {
                    keys.push(key.clone());
                }
            });
        (next, keys)
    }
}

impl Databases {
    /// How many keys of every database have the NO-EVICT flag, as Redis'
    /// `blessedKeysCount` gives `INFO`'s `blessed_keys`.
    #[must_use]
    pub fn blessed_keys(&self) -> usize {
        self.iter()
            .map(|db| db.entries.borrow().blessed_len())
            .sum()
    }
}
