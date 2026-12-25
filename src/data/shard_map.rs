//! A hash map from strings, split into shared shards so a clone costs a
//! pointer per group of shards and a write to it copies only one group's
//! pointers and the shard written. With shared keys, such as `Arc<str>`,
//! copying a shard copies pointers to its keys, not their bytes.
//!
//! The pointers per group make a clone grow with the map, but slowly: a
//! group covers thousands of entries.
//!
//! The map grows and shrinks one shard at a time by linear hashing, so no
//! single write rehashes the whole map. A write that grows or shrinks it
//! also copies the shard split or merged and its group, so it copies at
//! most two shards and two groups.
//!
//! A key's place in [`ShardMap::scan`]'s order comes from its hash alone,
//! and each shard holds one contiguous run of that order, so a scan can
//! resume from a cursor however the map grew or shrank in between.

use std::{borrow::Borrow, hash::Hash, sync::Arc};

use ahash::RandomState;
use hashbrown::HashTable;

/// The mean number of entries per shard the map grows at. A write to a
/// shared map copies the entries of one shard.
const SHARD: usize = 128;

/// The number of shards in a group. A write to a shared map copies a
/// pointer per group and the pointers of one group, so this keeps both
/// short for any map that fits in memory.
const GROUP: usize = 64;

/// The entries of one shard. A table rather than a map, so a key is
/// hashed once to find both its shard and its bucket in it.
type Shard<K, V> = HashTable<(K, V)>;

/// [`GROUP`] shards, shared between copies of a map until one writes.
type Group<K, V> = Arc<Vec<Arc<Shard<K, V>>>>;

/// The bits of a key's hash that pick its shard: the upper half, as the
/// lower bits pick a bucket within the shard, so the keys of one shard
/// still spread over its buckets.
fn spread(hash: u64) -> usize {
    usize::try_from(hash >> 32).unwrap_or(usize::MAX)
}

/// A key's place in [`ShardMap::scan`]'s order, from its hash: the bits
/// [`spread`] takes, reversed, then the rest. The shard a key is in
/// depends only on the low bits of `spread`, which reversed are the high
/// bits here, so every shard holds one contiguous run of this order, as
/// each of Redis' buckets holds one run of its reverse binary cursor.
fn scan_order(hash: u64) -> u64 {
    hash.reverse_bits() << 32 | hash & u64::from(u32::MAX)
}

/// Shard `i` of `groups`, for writing, after copying it and its group if
/// a clone shares them.
fn shard_in<K: Clone, V: Clone>(groups: &mut [Group<K, V>], i: usize) -> &mut Shard<K, V> {
    let group = Arc::make_mut(&mut groups[i / GROUP]);
    Arc::make_mut(&mut group[i % GROUP])
}

#[inline]
fn prefetch_for_read(at: *const u8) {
    #[cfg(target_arch = "aarch64")]
    // SAFETY: a prefetch is a hint: it never faults or changes memory.
    unsafe {
        std::arch::asm!("prfm pldl1keep, [{0}]", in(reg) at, options(nostack, preserves_flags, readonly));
    }
    #[cfg(target_arch = "x86_64")]
    // SAFETY: as above.
    unsafe {
        std::arch::x86_64::_mm_prefetch(at.cast::<i8>(), std::arch::x86_64::_MM_HINT_T0);
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    let _ = at;
}

/// Where a key belongs in a [`ShardMap`], whether or not it is there.
pub struct Place<'a, K, V> {
    hash: u64,
    shard: &'a Shard<K, V>,
}

impl<'a, K, V> Place<'a, K, V> {
    /// The table's control bytes locate the entry without reading it, which
    /// would wait for it. Rarely they give another key's entry.
    pub fn prefetch_entry(&self) {
        if let Some(entry) = self.shard.iter_hash(self.hash).next() {
            let start = std::ptr::from_ref(entry).cast::<u8>();
            // An entry of up to a cache line may span two.
            prefetch_for_read(start);
            prefetch_for_read(start.wrapping_add(std::mem::size_of::<(K, V)>() - 1));
        }
    }

    /// `key` must be the one this place was made for.
    pub fn get<Q>(&self, key: &Q) -> Option<&'a V>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        self.shard
            .find(self.hash, |(k, _)| k.borrow() == key)
            .map(|(_, v)| v)
    }
}

#[derive(Clone)]
pub struct ShardMap<K, V> {
    /// Shard `i` is `groups[i / GROUP][i % GROUP]`. With `n` shards and
    /// `high` the next power of two at or above `n`, a key hashing to `x`
    /// lives in shard `x % high`, or in shard `x % (high / 2)` when the
    /// former does not exist yet.
    groups: Vec<Group<K, V>>,
    /// The number of shards.
    shards: usize,
    len: usize,
    hasher: RandomState,
}

impl<K: Clone, V: Clone> Default for ShardMap<K, V> {
    fn default() -> Self {
        Self {
            groups: vec![Arc::new(vec![Arc::new(Shard::new())])],
            shards: 1,
            len: 0,
            hasher: RandomState::new(),
        }
    }
}

impl<K, V> ShardMap<K, V>
where
    K: Hash + Eq + Clone,
    V: Clone,
{
    fn hash<Q: Hash + ?Sized>(&self, key: &Q) -> u64 {
        self.hasher.hash_one(key)
    }

    fn shard_of(&self, hash: u64) -> usize {
        self.shard_of_spread(spread(hash))
    }

    fn shard_of_spread(&self, spread: usize) -> usize {
        let n = self.shards;
        let high = n.next_power_of_two();
        let i = spread & (high - 1);
        if i < n {
            i
        } else {
            i - high / 2
        }
    }

    #[inline]
    fn shard(&self, i: usize) -> &Shard<K, V> {
        &self.groups[i / GROUP][i % GROUP]
    }

    /// Shard `i`, for writing, after copying it and its group if a clone
    /// shares them.
    fn shard_mut(&mut self, i: usize) -> &mut Shard<K, V> {
        shard_in(&mut self.groups, i)
    }

    pub fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.get_key_value(key).map(|(_, value)| value)
    }

    pub fn get_key_value<Q>(&self, key: &Q) -> Option<(&K, &V)>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hash(key);
        self.shard(self.shard_of(hash))
            .find(hash, |(k, _)| k.borrow() == key)
            .map(|(k, v)| (k, v))
    }

    pub fn prefetch_shard<Q>(&self, key: &Q) -> Place<'_, K, V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hash(key);
        let shard = self.shard(self.shard_of(hash));
        prefetch_for_read(std::ptr::from_ref(shard).cast());
        Place { hash, shard }
    }

    /// The value at `key`, for writing, after copying its shard and group
    /// if a clone shares them and the key is there.
    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hash(key);
        let i = self.shard_of(hash);
        // Found before the shard is copied, at a place a copy keeps.
        let at = self
            .shard(i)
            .find_bucket_index(hash, |(k, _)| k.borrow() == key)?;
        Some(self.found_mut(i, at, hash, key))
    }

    /// The value at `key`, which was found at bucket `at` of shard `i`,
    /// for writing, after copying the shard and its group if a clone
    /// shares them. A copy of a table keeps each entry in its bucket; if
    /// one ever did not, the key is looked up again.
    fn found_mut<Q>(&mut self, i: usize, at: usize, hash: u64, key: &Q) -> &mut V
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let shard = self.shard_mut(i);
        let kept = shard.get_bucket(at).is_some_and(|(k, _)| k.borrow() == key);
        let found = if kept {
            shard.get_bucket_mut(at)
        } else {
            shard.find_mut(hash, |(k, _)| k.borrow() == key)
        };
        &mut found.expect("the key was just found").1
    }

    /// The value at `key`, for writing, inserting `make()` first if the
    /// key is absent, and whether it did. Copies the key's shard and group
    /// if a clone shares them, either way.
    pub fn get_or_insert_with<Q>(&mut self, key: &Q, make: impl FnOnce() -> V) -> (&mut V, bool)
    where
        K: Borrow<Q> + for<'a> From<&'a Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hash(key);
        let eq = |(k, _): &(K, V)| k.borrow() == key;
        let i = self.shard_of(hash);
        // Found before the shard is copied, at a place a copy keeps.
        if let Some(at) = self.shard(i).find_bucket_index(hash, eq) {
            return (self.found_mut(i, at, hash, key), false);
        }
        self.insert_new(hash, K::from(key), make());
        // Growing may have moved the key to the new shard.
        let i = self.shard_of(hash);
        let (_, value) = self
            .shard_mut(i)
            .find_mut(hash, eq)
            .expect("the key was just added");
        (value, true)
    }

    pub fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.get_key_value(key).is_some()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    /// The bytes of the map's own tables, apart from what its keys and
    /// values point to: its shards' buckets with their control bytes, then
    /// the shards' headers and the table of shards and groups.
    pub fn table_bytes(&self) -> (usize, usize) {
        let buckets: usize = self
            .groups
            .iter()
            .flat_map(|group| group.iter())
            .map(|shard| shard.allocation_size())
            .sum();
        let shards = self.shards * (size_of::<Arc<Shard<K, V>>>() + size_of::<Shard<K, V>>())
            + self.groups.len() * size_of::<Group<K, V>>();
        (buckets, shards)
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.iter().map(|(key, _)| key)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.iter().map(|(_, value)| value)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.groups
            .iter()
            .flat_map(|group| group.iter())
            .flat_map(|shard| shard.iter().map(|(k, v)| (k, v)))
    }

    /// Visits entries from a place `random` picks, a shard and an entry in
    /// it, through the rest of that shard and the shards after it,
    /// wrapping around, until `visit` returns false or every entry was
    /// visited once. Neighbours in a shard come in turn, as Redis'
    /// `dictGetSomeKeys` takes keys from neighbouring buckets.
    pub fn walk_from(&self, random: u64, mut visit: impl FnMut(&K, &V) -> bool) {
        if self.len == 0 {
            return;
        }
        let first = usize::try_from(random % self.shards as u64).unwrap_or(0);
        let len = self.shard(first).len();
        let skip = if len == 0 {
            0
        } else {
            usize::try_from((random >> 32) % len as u64).unwrap_or(0)
        };
        let shards = (first..self.shards).chain(0..first);
        for (n, i) in shards.enumerate() {
            let entries = self.shard(i).iter().skip(if n == 0 { skip } else { 0 });
            for (key, value) in entries {
                if !visit(key, value) {
                    return;
                }
            }
        }
        for (key, value) in self.shard(first).iter().take(skip) {
            if !visit(key, value) {
                return;
            }
        }
    }

    /// Inserts `value` under `key`. A key already present keeps its
    /// original pointer.
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let hash = self.hash(&key);
        let i = self.shard_of(hash);
        let shard = shard_in(&mut self.groups, i);
        if let Some((_, slot)) = shard.find_mut(hash, |(k, _)| *k == key) {
            return Some(std::mem::replace(slot, value));
        }
        let hasher = &self.hasher;
        shard.insert_unique(hash, (key, value), |(k, _)| hasher.hash_one(k));
        self.added();
        None
    }

    /// Inserts `key`, which is absent and has `hash`, growing the map if
    /// it is now full.
    fn insert_new(&mut self, hash: u64, key: K, value: V) {
        let i = self.shard_of(hash);
        let hasher = &self.hasher;
        shard_in(&mut self.groups, i)
            .insert_unique(hash, (key, value), |(k, _)| hasher.hash_one(k));
        self.added();
    }

    /// Counts an entry just inserted, growing the map if it is now full.
    fn added(&mut self) {
        self.len += 1;
        if self.len > self.shards * SHARD {
            self.grow();
        }
    }

    pub fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.remove_entry(key).map(|(_, value)| value)
    }

    pub fn remove_entry<Q>(&mut self, key: &Q) -> Option<(K, V)>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hash(key);
        let i = self.shard_of(hash);
        let eq = |(k, _): &(K, V)| k.borrow() == key;
        self.shard(i).find(hash, eq)?;
        let Ok(entry) = self.shard_mut(i).find_entry(hash, eq) else {
            unreachable!("the key was just found");
        };
        let (old, _) = entry.remove();
        self.len -= 1;
        if self.shards > 1 && self.len < self.shards * SHARD / 4 {
            self.shrink();
        }
        Some(old)
    }

    /// Adds shard `n`, taking the keys that now belong to it from the one
    /// shard they all came from.
    fn grow(&mut self) {
        let n = self.shards;
        let high = (n + 1).next_power_of_two();
        let hasher = self.hasher.clone();
        let hash = |(k, _): &(K, V)| hasher.hash_one(k);
        let mut moved = Shard::new();
        for entry in self
            .shard_mut(n - high / 2)
            .extract_if(|entry| spread(hash(entry)) & (high - 1) == n)
        {
            moved.insert_unique(hash(&entry), entry, hash);
        }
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
        let hasher = self.hasher.clone();
        let hash = |(k, _): &(K, V)| hasher.hash_one(k);
        let shard = self.shard_mut(into);
        for entry in Arc::unwrap_or_clone(last) {
            shard.insert_unique(hash(&entry), entry, hash);
        }
    }

    /// The shard that holds the keys at `at` in [`scan_order`], and where
    /// its run of that order ends, exclusive: `2^64` for the last run.
    fn shard_at(&self, at: u64) -> (usize, u128) {
        let spread = usize::try_from((at >> 32).reverse_bits() >> 32).unwrap_or(usize::MAX);
        let i = self.shard_of_spread(spread);
        // How many low bits of `spread` pick the shard: those below
        // `high` if the shard was split at that level, one fewer if not.
        let n = self.shards;
        let high = n.next_power_of_two();
        let split = i >= high / 2 || i + high / 2 < n;
        let bits = high.trailing_zeros() - u32::from(!split);
        // The orders from `at` on that share its top `bits` bits.
        let run = 1u128 << (64 - bits);
        let end = (u128::from(at) / run + 1) * run;
        (i, end)
    }

    /// Visits keys in [`scan_order`] from `cursor` on, as Redis' `SCAN`
    /// walks its buckets in reverse binary order: the keys of one shard at
    /// or past the cursor at a time, until `visit` has seen at least
    /// `count` keys or `shards` shards were walked. Keys at the same place
    /// in the order are never split between calls. Returns the cursor to
    /// resume from, or 0 once the order is exhausted.
    ///
    /// The order depends on the hash alone, not on how many shards there
    /// are, so a series of calls from 0 back to 0 visits every key that was
    /// in the map throughout, and visits it once, whatever was added or
    /// removed in between.
    pub fn scan(
        &self,
        cursor: u64,
        count: usize,
        shards: usize,
        mut visit: impl FnMut(&K, &V),
    ) -> u64 {
        let mut at = cursor;
        let mut seen = 0;
        let mut walked = 0;
        let mut found = Vec::new();
        loop {
            let (i, end) = self.shard_at(at);
            found.clear();
            found.extend(self.shard(i).iter().filter_map(|(key, value)| {
                let order = scan_order(self.hash(key));
                (order >= at).then_some((order, key, value))
            }));
            found.sort_unstable_by_key(|&(order, ..)| order);
            let mut keys = found.iter().peekable();
            while let Some(&(order, key, value)) = keys.next() {
                visit(key, value);
                seen += 1;
                if let Some(&&(next, ..)) = keys.peek() {
                    if seen >= count && next != order {
                        return next;
                    }
                }
            }
            walked += 1;
            // Past the last run: the scan is done.
            let Ok(next) = u64::try_from(end) else {
                return 0;
            };
            at = next;
            if seen >= count || walked >= shards {
                return at;
            }
        }
    }
}

impl<K, V> FromIterator<(K, V)> for ShardMap<K, V>
where
    K: Hash + Eq + Clone,
    V: Clone,
{
    fn from_iter<I: IntoIterator<Item = (K, V)>>(iter: I) -> Self {
        let mut map = Self::default();
        for (key, value) in iter {
            map.insert(key, value);
        }
        map
    }
}

impl<K: Clone + 'static, V: Clone + 'static> IntoIterator for ShardMap<K, V> {
    type Item = (K, V);
    type IntoIter = Box<dyn Iterator<Item = (K, V)>>;

    /// The entries, copying only the shards and groups a clone shares.
    fn into_iter(self) -> Self::IntoIter {
        Box::new(
            self.groups
                .into_iter()
                .flat_map(Arc::unwrap_or_clone)
                .flat_map(Arc::unwrap_or_clone),
        )
    }
}

impl<K, V, Q> std::ops::Index<&Q> for ShardMap<K, V>
where
    K: Borrow<Q> + Hash + Eq + Clone,
    Q: Hash + Eq + ?Sized,
    V: Clone,
{
    type Output = V;

    fn index(&self, key: &Q) -> &V {
        self.get(key).expect("no entry found for key")
    }
}

#[cfg(test)]
impl<K, V> ShardMap<K, V>
where
    K: Hash + Eq + Clone,
    V: Clone,
{
    fn all_shards(&self) -> impl Iterator<Item = &Arc<Shard<K, V>>> {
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
    use std::collections::{HashMap, HashSet};

    use super::*;

    /// Every key is in the shard `shard_of` picks, each shard holds the run
    /// of the scan order `shard_at` finds for its keys, and the counts add
    /// up.
    fn check(map: &ShardMap<Arc<str>, u32>) {
        assert_eq!(map.all_shards().count(), map.shards);
        for (i, shard) in map.all_shards().enumerate() {
            for (key, _) in shard.iter() {
                let hash = map.hash(key);
                assert_eq!(map.shard_of(hash), i);
                let order = scan_order(hash);
                let (at, end) = map.shard_at(order);
                assert_eq!(at, i);
                assert!(u128::from(order) < end);
            }
        }
        let total: usize = map.all_shards().map(|shard| shard.len()).sum();
        assert_eq!(total, map.len);
    }

    #[test]
    fn a_prefetched_place_holds_its_key() {
        let mut map: ShardMap<String, usize> = ShardMap::default();
        for i in 0..2000 {
            map.insert(i.to_string(), i);
        }
        for i in 0..2000 {
            let key = i.to_string();
            assert_eq!(map.prefetch_shard(&key).get(&key), Some(&i));
        }
        assert_eq!(map.prefetch_shard("missing").get("missing"), None);
    }

    #[test]
    fn behaves_like_a_hash_map() {
        let mut map: ShardMap<Arc<str>, u32> = ShardMap::default();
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
                assert_eq!(
                    map.remove_entry(key.as_str()).map(|(_, v)| v),
                    model.remove(&key)
                );
            }
            if step % 5_000 == 0 {
                check(&map);
                assert!(model
                    .iter()
                    .all(|(key, value)| map.get(key.as_str()) == Some(value)));
            }
        }
        for key in model.keys().cloned().collect::<Vec<_>>() {
            assert_eq!(
                map.remove_entry(key.as_str()).map(|(_, v)| v),
                model.remove(&key)
            );
        }
        check(&map);
        assert_eq!(map.shards, 1);
        assert_eq!(map.groups.len(), 1);
        assert_eq!(map.len, 0);
    }

    #[test]
    fn a_write_copies_one_shard_of_a_shared_map() {
        let mut map: ShardMap<Arc<str>, u32> = ShardMap::default();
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
        // A key found in the shared shard is written in the copy.
        let mut map = shared.clone();
        *map.get_mut("7").unwrap() = 70;
        *map.get_or_insert_with("8", || 0).0 = 80;
        assert_eq!((map.get("7"), map.get("8")), (Some(&70), Some(&80)));
        assert_eq!((shared.get("7"), shared.get("8")), (Some(&7), Some(&8)));
        let mut map = shared.clone();
        map.insert("6".into(), 1);
        map.remove_entry("5");
        assert_eq!(shared.get("6"), Some(&6));
        assert_eq!(shared.get("5"), Some(&5));
        assert_eq!(shared.get("new"), None);
        assert_eq!(map.get("6"), Some(&1));
        assert_eq!(map.get("5"), None);
    }

    /// Scans `map` from `cursor` with `count`, returning the keys visited
    /// and the next cursor.
    fn scan_once(map: &ShardMap<Arc<str>, u32>, cursor: u64, count: usize) -> (Vec<String>, u64) {
        let mut keys = Vec::new();
        let next = map.scan(cursor, count, usize::MAX, |key, _| {
            keys.push(key.to_string());
        });
        (keys, next)
    }

    #[test]
    fn a_scan_visits_every_key_once() {
        for n in [0u32, 1, 5, 127, 128, 129, 1_000, 20_000] {
            let mut map: ShardMap<Arc<str>, u32> = ShardMap::default();
            for i in 0..n {
                map.insert(i.to_string().into(), i);
            }
            let mut seen = HashSet::new();
            let mut cursor = 0;
            let mut calls = 0;
            loop {
                let (keys, next) = scan_once(&map, cursor, 10);
                for key in keys {
                    assert!(seen.insert(key), "visited twice");
                }
                calls += 1;
                cursor = next;
                if cursor == 0 {
                    break;
                }
            }
            assert_eq!(seen.len(), n as usize);
            // Close to `count` keys a call, not a shard's worth.
            assert!(calls >= n / 10, "{n} keys in {calls} calls");
        }
    }

    /// The guarantee Redis gives: a key there for the whole scan is
    /// visited, though the map grows and shrinks through many shard counts
    /// between the calls.
    #[test]
    fn a_scan_finds_every_key_kept_while_the_map_resizes() {
        let mut map: ShardMap<Arc<str>, u32> = ShardMap::default();
        for i in 0..5_000u32 {
            map.insert(format!("kept{i}").into(), i);
        }
        let mut seen = HashSet::new();
        let mut cursor = 0;
        let mut step = 0u32;
        loop {
            let (keys, next) = scan_once(&map, cursor, 7);
            seen.extend(keys);
            // Grow to tens of thousands of keys, then shrink back below
            // the start, so shards split and merge under the cursor.
            for _ in 0..40 {
                if step < 30_000 {
                    map.insert(format!("tmp{step}").into(), step);
                } else if step < 60_000 {
                    map.remove(format!("tmp{}", step - 30_000).as_str());
                }
                step += 1;
            }
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
        for i in 0..5_000u32 {
            assert!(seen.contains(&format!("kept{i}")), "kept{i} missed");
        }
    }

    #[test]
    fn a_scan_stops_after_the_shards_it_may_walk() {
        let mut map: ShardMap<Arc<str>, u32> = ShardMap::default();
        for i in 0..10_000u32 {
            map.insert(i.to_string().into(), i);
        }
        let mut visited = 0;
        let next = map.scan(0, usize::MAX, 1, |_, _| visited += 1);
        assert_eq!(visited, map.shard(0).len());
        assert_ne!(next, 0);
    }

    /// A walk from any place visits each key once, and stops when told.
    #[test]
    fn walk_from_visits_each_key_once_from_anywhere() {
        let mut map: ShardMap<Arc<str>, u32> = ShardMap::default();
        map.walk_from(7, |_, _| panic!("an empty map has nothing to visit"));
        for n in 0..1000 {
            map.insert(Arc::from(n.to_string()), n);
        }
        assert!(map.shards > 1);
        let mut firsts = HashSet::new();
        for random in [0, 1, 7, u64::MAX, 0xDEAD_BEEF_0000_0003, 1 << 40] {
            let mut seen = HashSet::new();
            map.walk_from(random, |_, &n| {
                assert!(seen.insert(n), "{n} visited twice");
                true
            });
            assert_eq!(seen.len(), 1000, "{random}");
            let mut first = None;
            let mut visits = 0;
            map.walk_from(random, |_, &n| {
                first.get_or_insert(n);
                visits += 1;
                visits < 10
            });
            assert_eq!(visits, 10);
            firsts.insert(first);
        }
        assert!(firsts.len() > 1, "every walk started at the same key");
    }
}
