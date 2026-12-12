//! A database's keys, with an index of the keys that have an expiry, as
//! Redis keeps `db->expires` beside `db->keys`, so the active expire cycle
//! (and eviction of volatile keys) samples those keys alone.

use std::ops::{Deref, Index};

use super::{Entry, Key};
use crate::data::shard_map::ShardMap;

/// The keys and their entries, and the keys that may have an expiry.
///
/// The index is a superset: [`Keyspace::insert`] adds a key stored with an
/// expiry, and [`Keyspace::note_expiry`] one given an expiry in place, and
/// a removed key leaves it, but a key persisted or overwritten without an
/// expiry stays indexed until [`Keyspace::scan_volatile`] next passes it
/// and drops it. So the index never outgrows the map, every write that can
/// give a key an expiry must go through one of those two, and one that
/// takes it away needs nothing. Reads go straight to the map,
/// through `Deref`; writes go through the methods here, which is why there
/// is no `DerefMut`.
///
/// The index, the cycle's cursor over it and the average TTL move with the
/// keys, as Redis' `swapdb` and `emptyData` move or reset them with
/// `db->expires`.
#[derive(Clone, Default)]
pub struct Keyspace {
    map: ShardMap<Key, Entry>,
    volatile: ShardMap<Key, ()>,
    /// Where the active expire cycle's scan of the index resumes, as
    /// Redis' `db->expires_cursor`.
    pub(in crate::data) expires_cursor: u64,
    /// The running average TTL, in milliseconds, of the keys the active
    /// expire cycle sampled that had not expired, as Redis' `db->avg_ttl`.
    pub(in crate::data) avg_ttl: u64,
}

impl Deref for Keyspace {
    type Target = ShardMap<Key, Entry>;

    fn deref(&self) -> &Self::Target {
        &self.map
    }
}

impl Index<&str> for Keyspace {
    type Output = Entry;

    fn index(&self, key: &str) -> &Entry {
        &self.map[key]
    }
}

impl Keyspace {
    /// Store `entry` at `key`, indexing the key if the entry has an expiry,
    /// and return the entry it replaced.
    pub fn insert(&mut self, key: Key, entry: Entry) -> Option<Entry> {
        if entry.expiry.is_some() && !self.volatile.contains_key(&key) {
            self.volatile.insert(key.clone(), ());
        }
        self.map.insert(key, entry)
    }

    /// Index `key`, which a write just gave an expiry in place.
    pub fn note_expiry(&mut self, key: &str) {
        if !self.volatile.contains_key(key) {
            self.volatile.insert(Key::from(key), ());
        }
    }

    /// The entry at `key`, to change. A change that gives it an expiry must
    /// be followed by [`Keyspace::note_expiry`].
    pub fn get_mut(&mut self, key: &str) -> Option<&mut Entry> {
        self.map.get_mut(key)
    }

    /// The entry at `key`, inserting `make()` if there is none, which must
    /// have no expiry, and whether it was inserted.
    pub fn get_or_insert_with(
        &mut self,
        key: &str,
        make: impl FnOnce() -> Entry,
    ) -> (&mut Entry, bool) {
        let (entry, inserted) = self.map.get_or_insert_with(key, make);
        debug_assert!(
            !inserted || entry.expiry.is_none(),
            "an entry inserted with an expiry is not indexed"
        );
        (entry, inserted)
    }

    /// Remove the entry at `key`, and the key from the index.
    pub fn remove(&mut self, key: &str) -> Option<Entry> {
        let entry = self.map.remove(key)?;
        // Persisted keys may be indexed too, so check the index, not the
        // entry's expiry.
        self.volatile.remove(key);
        Some(entry)
    }

    /// How many keys the index holds: those with an expiry, and any not yet
    /// dropped since they lost it.
    pub fn volatile_len(&self) -> usize {
        self.volatile.len()
    }

    /// Walk the index from a place `random` picks, as
    /// [`ShardMap::walk_from`] walks a map, until `visit` returns false.
    /// Each key is passed with its entry if it has an expiry, else with
    /// `None`, and then dropped from the index, as
    /// [`Keyspace::scan_volatile`] drops it, so a walk passes it once.
    pub fn walk_volatile_from(
        &mut self,
        random: u64,
        mut visit: impl FnMut(&Key, Option<&Entry>) -> bool,
    ) {
        let mut stale = Vec::new();
        let map = &self.map;
        self.volatile.walk_from(random, |key, ()| {
            let entry = map.get(key).filter(|entry| entry.expiry.is_some());
            if entry.is_none() {
                stale.push(key.clone());
            }
            visit(key, entry)
        });
        for key in stale {
            self.volatile.remove(&key);
        }
    }

    /// Visit the keys with an expiry from `cursor` on, as
    /// [`ShardMap::scan`] visits the index: until `count` indexed keys were
    /// seen or `shards` of its shards walked. Each key that has an expiry
    /// is passed with its entry; one that no longer does, or is gone, is
    /// dropped from the index. Returns the cursor to resume from, or 0 once
    /// the index has been walked.
    pub fn scan_volatile(
        &mut self,
        cursor: u64,
        count: usize,
        shards: usize,
        mut visit: impl FnMut(&Key, &Entry),
    ) -> u64 {
        let mut stale = Vec::new();
        let map = &self.map;
        let next = self
            .volatile
            .scan(cursor, count, shards, |key, ()| match map.get(key) {
                Some(entry) if entry.expiry.is_some() => visit(key, entry),
                _ => stale.push(key.clone()),
            });
        for key in stale {
            self.volatile.remove(&key);
        }
        next
    }
}

impl FromIterator<(Key, Entry)> for Keyspace {
    fn from_iter<I: IntoIterator<Item = (Key, Entry)>>(iter: I) -> Self {
        let mut keyspace = Keyspace::default();
        for (key, entry) in iter {
            keyspace.insert(key, entry);
        }
        keyspace
    }
}

impl IntoIterator for Keyspace {
    type Item = (Key, Entry);
    type IntoIter = <ShardMap<Key, Entry> as IntoIterator>::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        self.map.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::*;
    use crate::data::db::Value;

    fn entry(expiry: Option<u64>) -> Entry {
        Entry::with_expiry(
            Value::String(b"v"[..].into()),
            expiry.and_then(NonZeroU64::new),
        )
    }

    /// Every key the index passes on, walking it from 0 back to 0.
    fn volatile_keys(keyspace: &mut Keyspace) -> Vec<String> {
        let mut keys = Vec::new();
        let mut cursor = 0;
        loop {
            cursor = keyspace.scan_volatile(cursor, 10, 1, |key, _| keys.push(key.to_string()));
            if cursor == 0 {
                break;
            }
        }
        keys.sort();
        keys
    }

    #[test]
    fn only_keys_given_an_expiry_are_indexed_and_persisted_ones_leave_once_passed() {
        let mut keyspace = Keyspace::default();
        keyspace.insert("plain".into(), entry(None));
        keyspace.insert("timed".into(), entry(Some(10)));
        keyspace.insert("persisted".into(), entry(Some(10)));
        keyspace.insert("deleted".into(), entry(Some(10)));
        keyspace.get_mut("plain").unwrap().expiry = NonZeroU64::new(20);
        keyspace.note_expiry("plain");
        keyspace.get_mut("persisted").unwrap().expiry = None;
        keyspace.remove("deleted");
        // A removed key leaves at once; a persisted one once passed.
        assert_eq!(keyspace.volatile_len(), 3);
        assert_eq!(volatile_keys(&mut keyspace), ["plain", "timed"]);
        assert_eq!(keyspace.volatile_len(), 2);
    }

    #[test]
    fn a_collected_keyspace_indexes_its_keys_with_an_expiry() {
        let mut keyspace: Keyspace = (0..300)
            .map(|i| (Key::from(i.to_string()), entry((i % 3 == 0).then_some(5))))
            .collect();
        assert_eq!(keyspace.volatile_len(), 100);
        assert_eq!(volatile_keys(&mut keyspace).len(), 100);
    }
}
