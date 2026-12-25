//! A database's keys, with an index of those that have an expiry, so the active
//! expire cycle and eviction of volatile keys sample those alone, and an index
//! of those `BLESS` protects from eviction.

use std::ops::{Deref, Index};

use super::{Entry, Key};
use crate::data::shard_map::ShardMap;

/// The index of volatile keys is a superset. [`Keyspace::insert`] and
/// [`Keyspace::note_expiry`] add to it, and every write that can give a key an
/// expiry must go through one of them. A removed key leaves it at once, but one
/// persisted or overwritten without an expiry stays until
/// [`Keyspace::scan_volatile`] next passes it.
///
/// The index of blessed keys is exact: it holds the keys whose entry has
/// [`Entry::no_evict`].
///
/// Reads go straight to the map, through `Deref`. There is no `DerefMut`, as a
/// write around the methods here would miss the indexes. The indexes, the
/// cursor and the average TTL move with the keys on `SWAPDB`.
#[derive(Clone, Default)]
pub struct Keyspace {
    map: ShardMap<Key, Entry>,
    volatile: ShardMap<Key, ()>,
    blessed: ShardMap<Key, ()>,
    /// Where the active expire cycle's scan of the index resumes.
    pub(in crate::data) expires_cursor: u64,
    /// The running average TTL, in milliseconds, of the keys the active expire
    /// cycle sampled that had not expired.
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
    /// A value stored over another keeps its NO-EVICT flag, as in Redis; to
    /// store a new key in place of the old, as `RENAME` does, remove the old
    /// first.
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

    /// Must follow a write that gives `key` an expiry in place.
    pub fn note_expiry(&mut self, key: &[u8]) {
        if !self.volatile.contains_key(key) {
            self.volatile.insert(Key::from(key), ());
        }
    }

    /// A change that gives the entry an expiry must be followed by
    /// [`Keyspace::note_expiry`].
    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.map.get_mut(key)
    }

    /// `make()` must have no expiry and no NO-EVICT flag, as it is not indexed.
    /// Also returns whether it was inserted.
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

    pub fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let entry = self.map.remove(key)?;
        // Persisted keys may be indexed too, so check the index, not the
        // entry's expiry.
        self.volatile.remove(key);
        // Checked by key too: an expired blessed entry replaced in place has
        // lost its flag before it is removed.
        self.blessed.remove(key);
        Some(entry)
    }

    /// Returns whether the flag changed, or `None` if there is no entry.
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

    /// For an entry replaced in place, through
    /// [`Keyspace::get_or_insert_with`], by one without the flag.
    pub fn unbless_replaced(&mut self, key: &[u8]) {
        debug_assert!(!self.map.get(key).is_some_and(|entry| entry.no_evict));
        self.blessed.remove(key);
    }

    pub fn blessed_len(&self) -> usize {
        self.blessed.len()
    }

    /// As [`ShardMap::scan`].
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

    /// Includes keys that lost their expiry and are not yet dropped from the
    /// index.
    pub fn volatile_len(&self) -> usize {
        self.volatile.len()
    }

    /// As [`ShardMap::walk_from`]. A key that no longer has an expiry is passed
    /// with `None` and then dropped from the index.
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

    /// As [`ShardMap::scan`], with `count` and `shards` counting indexed keys.
    /// One that no longer has an expiry is not visited, but dropped from the
    /// index.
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

    #[test]
    fn the_blessed_index_follows_the_flag() {
        let mut keyspace = Keyspace::default();
        keyspace.insert("a".into(), entry(None));
        keyspace.insert("b".into(), entry(None));
        assert_eq!(keyspace.set_no_evict(b"a", true), Some(true));
        assert_eq!(keyspace.set_no_evict(b"a", true), Some(false));
        assert_eq!(keyspace.set_no_evict(b"missing", true), None);
        assert_eq!(keyspace.blessed_len(), 1);
        keyspace.insert("a".into(), entry(Some(5)));
        assert!(keyspace[b"a"].no_evict);
        assert_eq!(keyspace.blessed_len(), 1);
        let mut blessed = Vec::new();
        assert_eq!(
            keyspace.scan_blessed(0, 10, usize::MAX, |key, _| blessed.push(key.clone())),
            0
        );
        assert_eq!(blessed, ["a"]);
        keyspace.remove(b"a");
        assert_eq!(keyspace.blessed_len(), 0);
        keyspace.insert("a".into(), entry(None));
        assert!(!keyspace[b"a"].no_evict);
        assert_eq!(keyspace.set_no_evict(b"b", true), Some(true));
        assert_eq!(keyspace.set_no_evict(b"b", false), Some(true));
        assert_eq!(keyspace.blessed_len(), 0);
    }

    /// A write to an expired key replaces its entry in place, which loses the
    /// flag before the key is removed.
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
