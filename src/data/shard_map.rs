//! A hash map from shared strings, split into shared shards so a clone
//! costs a pointer per group of shards and a write to it copies only one
//! group's pointers and the shard written. Copying a shard copies pointers
//! to its keys, not their bytes.
//!
//! The pointers per group make a clone grow with the map, but slowly: a
//! group covers thousands of entries.
//!
//! The map grows and shrinks one shard at a time by linear hashing, so no
//! single write rehashes the whole map. A write that grows or shrinks it
//! also copies the shard split or merged and its group, so it copies at
//! most two shards and two groups.

use std::{collections::HashMap, sync::Arc};

use ahash::RandomState;

/// The mean number of entries per shard the map grows at. A write to a
/// shared map copies the entries of one shard.
const SHARD: usize = 128;

/// The number of shards in a group. A write to a shared map copies a
/// pointer per group and the pointers of one group, so this keeps both
/// short for any map that fits in memory.
const GROUP: usize = 64;

type Shard<V> = HashMap<Arc<str>, V, RandomState>;

/// The hash that picks a key's shard. It takes the upper half of the
/// shards' own hash, whose lower bits pick a bucket within the shard, so
/// the keys of one shard still spread over its buckets.
fn spread(hasher: &RandomState, key: &str) -> usize {
    usize::try_from(hasher.hash_one(key) >> 32).unwrap_or(usize::MAX)
}

#[derive(Clone)]
pub struct ShardMap<V> {
    /// Shard `i` is `groups[i / GROUP][i % GROUP]`. With `n` shards and
    /// `high` the next power of two at or above `n`, a key hashing to `x`
    /// lives in shard `x % high`, or in shard `x % (high / 2)` when the
    /// former does not exist yet.
    groups: Vec<Arc<Vec<Arc<Shard<V>>>>>,
    /// The number of shards.
    shards: usize,
    len: usize,
    hasher: RandomState,
}

impl<V: Clone> Default for ShardMap<V> {
    fn default() -> Self {
        let hasher = RandomState::new();
        let shard = Arc::new(Shard::with_hasher(hasher.clone()));
        Self {
            groups: vec![Arc::new(vec![shard])],
            shards: 1,
            len: 0,
            hasher,
        }
    }
}

impl<V: Clone> ShardMap<V> {
    fn shard_of(&self, key: &str) -> usize {
        let n = self.shards;
        let high = n.next_power_of_two();
        let i = spread(&self.hasher, key) & (high - 1);
        if i < n {
            i
        } else {
            i - high / 2
        }
    }

    fn shard(&self, i: usize) -> &Shard<V> {
        &self.groups[i / GROUP][i % GROUP]
    }

    /// Shard `i`, for writing, after copying it and its group if a clone
    /// shares them.
    fn shard_mut(&mut self, i: usize) -> &mut Shard<V> {
        let group = Arc::make_mut(&mut self.groups[i / GROUP]);
        Arc::make_mut(&mut group[i % GROUP])
    }

    pub fn get(&self, key: &str) -> Option<&V> {
        self.shard(self.shard_of(key)).get(key)
    }

    pub fn get_key_value(&self, key: &str) -> Option<(&Arc<str>, &V)> {
        self.shard(self.shard_of(key)).get_key_value(key)
    }

    /// Inserts `value` under `key`. A key already present keeps its
    /// original pointer.
    pub fn insert(&mut self, key: Arc<str>, value: V) -> Option<V> {
        let i = self.shard_of(&key);
        let old = self.shard_mut(i).insert(key, value);
        if old.is_none() {
            self.len += 1;
            if self.len > self.shards * SHARD {
                self.grow();
            }
        }
        old
    }

    pub fn remove_entry(&mut self, key: &str) -> Option<(Arc<str>, V)> {
        let i = self.shard_of(key);
        if !self.shard(i).contains_key(key) {
            return None;
        }
        let old = self.shard_mut(i).remove_entry(key);
        self.len -= 1;
        if self.shards > 1 && self.len < self.shards * SHARD / 4 {
            self.shrink();
        }
        old
    }

    /// Adds shard `n`, taking the keys that now belong to it from the one
    /// shard they all came from.
    fn grow(&mut self) {
        let n = self.shards;
        let high = (n + 1).next_power_of_two();
        let hasher = self.hasher.clone();
        let mut moved = Shard::with_hasher(hasher.clone());
        moved.extend(
            self.shard_mut(n - high / 2)
                .extract_if(|key, _| spread(&hasher, key) & (high - 1) == n),
        );
        if n.is_multiple_of(GROUP) {
            self.groups.push(Arc::new(Vec::with_capacity(GROUP)));
        }
        let last = self.groups.last_mut().expect("a map has a group");
        Arc::make_mut(last).push(Arc::new(moved));
        self.shards += 1;
    }

    /// Removes the last shard, returning its keys to the shard they came
    /// from.
    fn shrink(&mut self) {
        let n = self.shards;
        let group = self.groups.last_mut().expect("a map has a group");
        let last = Arc::make_mut(group).pop().expect("a group has a shard");
        if group.is_empty() {
            self.groups.pop();
        }
        self.shards -= 1;
        let into = n - 1 - n.next_power_of_two() / 2;
        self.shard_mut(into).extend(Arc::unwrap_or_clone(last));
    }
}

#[cfg(test)]
impl<V: Clone> ShardMap<V> {
    fn all_shards(&self) -> impl Iterator<Item = &Arc<Shard<V>>> {
        self.groups.iter().flat_map(|group| group.iter())
    }

    /// The number of shards and groups in this map that `other` does not
    /// share.
    pub fn parts_not_shared_with(&self, other: &Self) -> usize {
        let groups = self
            .groups
            .iter()
            .filter(|mine| !other.groups.iter().any(|theirs| Arc::ptr_eq(mine, theirs)))
            .count();
        let theirs: std::collections::HashSet<_> = other.all_shards().map(Arc::as_ptr).collect();
        let shards = self
            .all_shards()
            .filter(|mine| !theirs.contains(&Arc::as_ptr(mine)))
            .count();
        groups + shards
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every key is in the shard `shard_of` picks, and the counts add up.
    fn check(map: &ShardMap<u32>) {
        assert_eq!(map.all_shards().count(), map.shards);
        for (i, shard) in map.all_shards().enumerate() {
            assert!(shard.keys().all(|key| map.shard_of(key) == i));
        }
        let total: usize = map.all_shards().map(|shard| shard.len()).sum();
        assert_eq!(total, map.len);
    }

    #[test]
    fn behaves_like_a_hash_map() {
        let mut map = ShardMap::default();
        let mut model = HashMap::new();
        // Grows through many shard and group counts, then shrinks back to
        // one shard.
        let mut seed: u32 = 3;
        for step in 0..120_000u32 {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            let key = ((seed >> 8) % 30_000).to_string();
            if step < 60_000 {
                assert_eq!(
                    map.insert(key.as_str().into(), step),
                    model.insert(key, step)
                );
            } else {
                assert_eq!(map.remove_entry(&key).map(|(_, v)| v), model.remove(&key));
            }
            if step % 5_000 == 0 {
                check(&map);
                assert!(model.iter().all(|(key, value)| map.get(key) == Some(value)));
            }
        }
        for key in model.keys().cloned().collect::<Vec<_>>() {
            assert_eq!(map.remove_entry(&key).map(|(_, v)| v), model.remove(&key));
        }
        check(&map);
        assert_eq!(map.shards, 1);
        assert_eq!(map.groups.len(), 1);
        assert_eq!(map.len, 0);
    }

    #[test]
    fn a_write_copies_one_shard_of_a_shared_map() {
        let mut map = ShardMap::default();
        for i in 0..100_000u32 {
            map.insert(i.to_string().into(), i);
        }
        let shared = map.clone();
        map.insert("new".into(), 0);
        map.remove_entry("5");
        map.insert("6".into(), 1);
        // Three shards and their groups at most, plus a shard that an
        // insert split off.
        assert!(map.parts_not_shared_with(&shared) <= 7);
        assert_eq!(shared.get("6"), Some(&6));
        assert_eq!(shared.get("5"), Some(&5));
        assert_eq!(shared.get("new"), None);
        assert_eq!(map.get("6"), Some(&1));
        assert_eq!(map.get("5"), None);
    }
}
