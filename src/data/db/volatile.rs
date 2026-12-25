//! A database's keys, with an index of the keys that have an expiry, as
//! Redis keeps `db->expires` beside `db->keys`, so the active expire cycle
//! (and eviction of volatile keys) samples those keys alone, and an index
//! of the keys `BLESS` protects from eviction, as Redis keeps
//! `db->blessed_keys`.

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
/// The index of blessed keys is exact: it holds the keys whose entry has
/// [`Entry::no_evict`], for `BLESS SCAN` and `INFO`'s `blessed_keys`.
/// [`Keyspace::insert`] and [`Keyspace::set_no_evict`] add a key to it, and
/// [`Keyspace::remove`] takes one out.
///
/// The indexes, the cycle's cursor and the average TTL move with the keys,
/// as Redis' `swapdb` and `emptyData` move or reset them with
/// `db->expires` and `db->blessed_keys`.
#[derive(Clone, Default)]
pub struct Keyspace {
    map: ShardMap<Key, Entry>,
    volatile: ShardMap<Key, ()>,
    blessed: ShardMap<Key, ()>,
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

impl Index<&[u8]> for Keyspace {
    type Output = Entry;

    fn index(&self, key: &[u8]) -> &Entry {
        &self.map[key]
    }
}

impl Keyspace {
    /// Store `entry` at `key`, indexing the key if the entry has an expiry,
    /// and return the entry it replaced. A value stored over another keeps
    /// its NO-EVICT flag, as Redis' `dbSetValue` copies it; to store a new
    /// key in place of the old, as `RENAME` does, remove the old first.
    pub fn insert(&mut self, key: Key, entry: Entry) -> Option<Entry> {
        self.replace(&key, entry)
            .map_or_else(|entry| self.insert_new(key, entry), Some)
    }

    /// Makes a [`Key`] only if the key is new: after copying a large value,
    /// the CPU cannot read a fresh key back until it has stored the whole copy.
    pub fn put(&mut self, key: &[u8], entry: Entry) -> Option<Entry> {
        self.replace(key, entry)
            .map_or_else(|entry| self.insert_new(Key::from(key), entry), Some)
    }

    /// Gives `entry` back as the error if `key` is absent.
    fn replace(&mut self, key: &[u8], mut entry: Entry) -> Result<Entry, Entry> {
        let Some(old) = self.map.get_mut(key) else {
            return Err(entry);
        };
        entry.no_evict |= old.no_evict;
        let (expires, blessed) = (entry.expiry.is_some(), entry.no_evict);
        let old = std::mem::replace(old, entry);
        if expires {
            self.note_expiry(key);
        }
        if blessed && !self.blessed.contains_key(key) {
            self.blessed.insert(Key::from(key), ());
        }
        Ok(old)
    }

    fn insert_new(&mut self, key: Key, entry: Entry) -> Option<Entry> {
        if entry.expiry.is_some() {
            self.note_expiry(&key);
        }
        if entry.no_evict && !self.blessed.contains_key(&key) {
            self.blessed.insert(key.clone(), ());
        }
        self.map.insert(key, entry)
    }

    /// Index `key`, which a write just gave an expiry in place.
    pub fn note_expiry(&mut self, key: &[u8]) {
        if !self.volatile.contains_key(key) {
            self.volatile.insert(Key::from(key), ());
        }
    }

    /// The entry at `key`, to change. A change that gives it an expiry must
    /// be followed by [`Keyspace::note_expiry`].
    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.map.get_mut(key)
    }

    /// The entry at `key`, inserting `make()` if there is none, which must
    /// have no expiry, and whether it was inserted.
    pub fn get_or_insert_with(
        &mut self,
        key: &[u8],
        make: impl FnOnce() -> Entry,
    ) -> (&mut Entry, bool) {
        let (entry, inserted) = self.map.get_or_insert_with(key, make);
        debug_assert!(
            !inserted || (entry.expiry.is_none() && !entry.no_evict),
            "an entry inserted with an expiry or NO-EVICT is not indexed"
        );
        (entry, inserted)
    }

    /// Remove the entry at `key`, and the key from the indexes.
    pub fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let entry = self.map.remove(key)?;
        // Persisted keys may be indexed too, so check the index, not the
        // entry's expiry.
        self.volatile.remove(key);
        // Checked by key too: an expired blessed entry replaced in place
        // has lost its flag before it is removed.
        self.blessed.remove(key);
        Some(entry)
    }

    /// Set or clear the NO-EVICT flag of the entry at `key`, as Redis'
    /// `blessSetNoEvict`. Returns whether it changed, or `None` if there is
    /// no entry.
    pub fn set_no_evict(&mut self, key: &[u8], no_evict: bool) -> Option<bool> {
        let entry = self.map.get_mut(key)?;
        if entry.no_evict == no_evict {
            return Some(false);
        }
        entry.no_evict = no_evict;
        if no_evict {
            self.blessed.insert(Key::from(key), ());
        } else {
            self.blessed.remove(key);
        }
        Some(true)
    }

    /// Take `key` out of the index of blessed keys, after its entry was
    /// replaced in place, through [`Keyspace::get_or_insert_with`], by one
    /// without the flag.
    pub fn unbless_replaced(&mut self, key: &[u8]) {
        debug_assert!(!self.map.get(key).is_some_and(|entry| entry.no_evict));
        self.blessed.remove(key);
    }

    /// How many keys have the NO-EVICT flag.
    pub fn blessed_len(&self) -> usize {
        self.blessed.len()
    }

    /// Visit the keys with the NO-EVICT flag from `cursor` on, with their
    /// entries, as [`ShardMap::scan`] visits the index. Returns the cursor
    /// to resume from, or 0 once the index has been walked.
    pub fn scan_blessed(
        &self,
        cursor: u64,
        count: usize,
        shards: usize,
        mut visit: impl FnMut(&Key, &Entry),
    ) -> u64 {
        let map = &self.map;
        self.blessed.scan(cursor, count, shards, |key, ()| {
            if let Some(entry) = map.get(key) {
                visit(key, entry);
            }
        })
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
    fn volatile_keys(keyspace: &mut Keyspace) -> Vec<Key> {
        let mut keys = Vec::new();
        let mut cursor = 0;
        loop {
            cursor = keyspace.scan_volatile(cursor, 10, 1, |key, _| keys.push(key.clone()));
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
        keyspace.get_mut(b"plain").unwrap().expiry = NonZeroU64::new(20);
        keyspace.note_expiry(b"plain");
        keyspace.get_mut(b"persisted").unwrap().expiry = None;
        keyspace.remove(b"deleted");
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

    /// The index of blessed keys follows the flag: set, kept by a value
    /// stored over the key, gone with the key, and cleared.
    #[test]
    fn the_blessed_index_follows_the_flag() {
        let mut keyspace = Keyspace::default();
        keyspace.insert("a".into(), entry(None));
        keyspace.insert("b".into(), entry(None));
        assert_eq!(keyspace.set_no_evict(b"a", true), Some(true));
        assert_eq!(keyspace.set_no_evict(b"a", true), Some(false));
        assert_eq!(keyspace.set_no_evict(b"missing", true), None);
        assert_eq!(keyspace.blessed_len(), 1);
        // Overwritten, it stays blessed.
        keyspace.insert("a".into(), entry(Some(5)));
        assert!(keyspace[b"a"].no_evict);
        assert_eq!(keyspace.blessed_len(), 1);
        let mut blessed = Vec::new();
        assert_eq!(
            keyspace.scan_blessed(0, 10, usize::MAX, |key, _| blessed.push(key.clone())),
            0
        );
        assert_eq!(blessed, ["a"]);
        // Removed and stored again, it is not.
        keyspace.remove(b"a");
        assert_eq!(keyspace.blessed_len(), 0);
        keyspace.insert("a".into(), entry(None));
        assert!(!keyspace[b"a"].no_evict);
        assert_eq!(keyspace.set_no_evict(b"b", true), Some(true));
        assert_eq!(keyspace.set_no_evict(b"b", false), Some(true));
        assert_eq!(keyspace.blessed_len(), 0);
    }

    /// An expired blessed entry replaced in place, as a write to an expired
    /// key does, loses its flag before it is removed; the index still
    /// lets go of the key.
    #[test]
    fn a_blessed_key_replaced_in_place_then_removed_leaves_the_index() {
        let mut keyspace = Keyspace::default();
        keyspace.insert("a".into(), entry(None));
        keyspace.set_no_evict(b"a", true);
        *keyspace.get_mut(b"a").unwrap() = entry(None);
        keyspace.remove(b"a");
        assert_eq!(keyspace.blessed_len(), 0);
        keyspace.insert("a".into(), entry(None));
        let mut blessed = Vec::new();
        keyspace.scan_blessed(0, 10, usize::MAX, |key, _| blessed.push(key.clone()));
        assert_eq!(blessed, Vec::<Key>::new());
    }
}
