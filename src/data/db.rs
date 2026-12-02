use std::{
    borrow::ToOwned,
    cell::{Cell, RefCell},
    collections::{HashMap, VecDeque},
    fs, io,
    path::PathBuf,
    rc::Rc,
    sync::Arc,
    time::SystemTime,
};

use ahash::RandomState;
use anyhow::{bail, Result};
use compact_str::CompactString;
use futures::future::select_all;
use glob::Pattern;
use tokio::{
    sync::{mpsc, oneshot},
    time::{self, Duration, Instant},
};

use crate::geo::{decode, get_distance};
use crate::types::{RedisError, StringRecord, XReadBlockType};

use super::rdb;
use super::sorted_set::SortedSetRecord;
use super::stream::{StreamEntryId, StreamFields, StreamRecord, StreamValue};

pub enum RecordType {
    String(StringRecord),
    Stream(StreamRecord),
    List(VecDeque<String>),
    SortedSet(SortedSetRecord),
}

pub struct RedisData {
    pub(super) record: RecordType,
    pub(super) expiry: Option<SystemTime>,
}

impl RedisData {
    pub fn new(record: RecordType, expiry: Option<SystemTime>) -> Self {
        RedisData { record, expiry }
    }

    pub(super) fn new_stream(key: &str) -> Self {
        RedisData {
            record: RecordType::Stream(StreamRecord::new(key)),
            expiry: None,
        }
    }

    pub(super) fn new_sorted_set() -> Self {
        RedisData {
            record: RecordType::SortedSet(SortedSetRecord::new()),
            expiry: None,
        }
    }

    pub(super) fn is_expired(&self) -> bool {
        let Some(expiry) = self.expiry else {
            return false;
        };
        expiry < SystemTime::now()
    }
}

/// Store key. Keys up to 24 bytes live inline in the map bucket, so a lookup
/// compares them without chasing a pointer to a separate heap allocation.
pub(super) type Key = CompactString;

type Map<K, V> = HashMap<K, V, RandomState>;

/// The keyspace. It is owned by one thread, so the maps need no locks; a
/// borrow must never be held across an `.await`.
#[derive(Default)]
pub struct Store {
    pub(super) entries: RefCell<Map<Key, RedisData>>,
    list_waiters: RefCell<Map<String, VecDeque<oneshot::Sender<()>>>>,
    watchers: RefCell<Map<String, Vec<Rc<Cell<bool>>>>>,
}

impl Store {
    /// # Errors
    /// Returns an error if the RDB file exists but cannot be read or parsed.
    pub fn from_path(dir: &Option<PathBuf>, dbfilename: &Option<String>) -> Result<Rc<Self>> {
        if let (Some(dir), Some(filename)) = (dir, dbfilename) {
            let path = dir.join(filename);
            if path.exists() {
                let file = io::BufReader::new(fs::File::open(&path)?);
                return Ok(Self::new_with_entries(rdb::load(file)?).to_shared());
            }
        }
        Ok(Self::default().to_shared())
    }

    #[must_use]
    pub fn new_with_entries(entries: HashMap<String, RedisData>) -> Self {
        Store {
            entries: RefCell::new(
                entries
                    .into_iter()
                    .map(|(key, data)| (Key::from(key), data))
                    .collect(),
            ),
            ..Self::default()
        }
    }

    /// Replace the whole dataset with the contents of an RDB file, as a
    /// replica does on a full resync. Every watched key counts as modified.
    ///
    /// # Errors
    /// Returns an error if the RDB cannot be parsed; the store is unchanged.
    pub fn load_rdb(&self, rdb: &[u8]) -> Result<()> {
        let entries = rdb::load(rdb)?;
        *self.entries.borrow_mut() = entries
            .into_iter()
            .map(|(key, data)| (Key::from(key), data))
            .collect();
        for flag in self.watchers.borrow().values().flatten() {
            flag.set(true);
        }
        Ok(())
    }

    #[must_use]
    pub fn to_shared(self) -> Rc<Self> {
        Rc::new(self)
    }

    fn notify_list_waiters(&self, key: &str) {
        let mut waiters = self.list_waiters.borrow_mut();
        let Some(wait_queue) = waiters.get_mut(key) else {
            return;
        };
        // Notify the first waiter
        while let Some(sender) = wait_queue.pop_front() {
            if sender.send(()).is_ok() {
                return;
            }
        }
    }

    pub fn add_watcher(&self, key: &str, flag: Rc<Cell<bool>>) {
        self.watchers
            .borrow_mut()
            .entry(key.to_string())
            .or_default()
            .push(flag);
    }

    pub fn remove_watcher(&self, key: &str, flag: &Rc<Cell<bool>>) {
        let mut watchers = self.watchers.borrow_mut();
        let Some(list) = watchers.get_mut(key) else {
            return;
        };
        list.retain(|f| !Rc::ptr_eq(f, flag));
        if list.is_empty() {
            watchers.remove(key);
        }
    }

    pub fn notify_watchers(&self, key: &str) {
        if let Some(list) = self.watchers.borrow().get(key) {
            for flag in list {
                flag.set(true);
            }
        }
    }

    #[must_use]
    pub fn db_size(&self) -> usize {
        self.entries.borrow().len()
    }

    pub fn flushall(&self) {
        self.entries.borrow_mut().clear();
    }

    /// Run `f` on the string value at `key` while the map is borrowed, so the
    /// caller can read it without cloning. `f` gets `None` for a missing,
    /// expired, or non-string key. `f` must not touch the store.
    /// Bring the entries for `keys`, and the counters of the strings they
    /// hold, into cache before a batch of reads runs. The lookups here are
    /// independent, so the CPU overlaps their memory accesses; done one
    /// command at a time, each miss would wait for the last. Redis 8 does
    /// the same for batches of commands from its I/O threads.
    pub fn prefetch_strings<'a>(&self, keys: impl IntoIterator<Item = &'a str>) {
        let entries = self.entries.borrow();
        for key in keys {
            if let Some(RedisData {
                record: RecordType::String(StringRecord::String(value)),
                ..
            }) = entries.get(key)
            {
                // Reading the value takes its reference count, a write.
                prefetch_for_write(Arc::as_ptr(value).cast::<u8>());
            }
        }
    }

    /// Run `f` on the string at `key`, or on `None` if the key is missing.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds another type.
    pub fn with_string<R>(
        &self,
        key: &str,
        f: impl FnOnce(Option<&StringRecord>) -> R,
    ) -> Result<R> {
        let mut entries = self.entries.borrow_mut();
        let Some(entry) = entries.get(key) else {
            return Ok(f(None));
        };
        if entry.is_expired() {
            entries.remove(key);
            return Ok(f(None));
        }
        match &entry.record {
            RecordType::String(rec) => Ok(f(Some(rec))),
            _ => bail!(RedisError::WrongType),
        }
    }

    pub fn set(&self, key: &str, value: StringRecord, expiry: Option<SystemTime>) {
        self.notify_watchers(key);
        self.entries.borrow_mut().insert(
            Key::from(key),
            RedisData::new(RecordType::String(value), expiry),
        );
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-string value.
    pub fn incr(&self, key: &str) -> Result<i64> {
        self.with_record_mut(key, |rec: &mut StringRecord| Ok((rec.incr()?, true)))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn rpush(&self, key: &str, elements: &[&str]) -> Result<i64> {
        let len = self.with_record_mut(key, |list: &mut VecDeque<String>| {
            for element in elements {
                list.push_back(element.to_string());
            }
            Ok((i64::try_from(list.len()).unwrap_or(i64::MAX), true))
        })?;
        self.notify_list_waiters(key);
        Ok(len)
    }

    /// # Errors
    /// Returns `WrongType` if any key holds a non-list value.
    pub async fn blpop(&self, keys: &[&str], timeout: f64) -> Result<Option<(String, String)>> {
        let deadline = if timeout > 0.0 {
            Some(Instant::now() + Duration::from_secs_f64(timeout))
        } else {
            None
        };

        loop {
            // 1. Non-blocking check for data, respecting key order.
            for &key in keys {
                let popped: Option<String> =
                    self.with_record_get_mut(key, |list: &mut VecDeque<String>| {
                        let popped = list.pop_front();
                        let changed = popped.is_some();
                        Ok((popped, changed))
                    })?;
                if let Some(val) = popped {
                    return Ok(Some((key.to_string(), val)));
                }
            }

            // 2. Register a waiter for each key
            let receivers: Vec<_> = {
                let mut waiters = self.list_waiters.borrow_mut();
                keys.iter()
                    .map(|key| {
                        let (tx, rx) = oneshot::channel();
                        waiters.entry(key.to_string()).or_default().push_back(tx);
                        rx
                    })
                    .collect()
            };

            // 3. Wait for a notification or timeout
            let wait_all = select_all(receivers);
            let Some(deadline) = deadline else {
                let _ = wait_all.await;
                continue;
            };
            let now = Instant::now();
            if now >= deadline {
                return Ok(None);
            }
            let remaining_duration = deadline - now;
            if time::timeout(remaining_duration, wait_all).await.is_err() {
                return Ok(None);
            }

            // 4. Loop back to check for data again
        }
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn lpop(&self, key: &str, count: usize) -> Result<Vec<String>> {
        self.with_record_get_mut(key, |list: &mut VecDeque<String>| {
            let mut result = Vec::with_capacity(count);
            for _ in 0..count {
                if let Some(val) = list.pop_front() {
                    result.push(val);
                } else {
                    break;
                }
            }
            let changed = !result.is_empty();
            Ok((result, changed))
        })
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn lpush(&self, key: &str, elements: &[&str]) -> Result<i64> {
        let len = self.with_record_mut(key, |list: &mut VecDeque<String>| {
            for element in elements {
                list.push_front(element.to_string());
            }
            Ok((i64::try_from(list.len()).unwrap_or(i64::MAX), true))
        })?;
        self.notify_list_waiters(key);
        Ok(len)
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn lrange(&self, key: &str, start: i64, end: i64) -> Result<Vec<String>> {
        let entries = self.entries.borrow();
        let Some(entry) = entries.get(key) else {
            return Ok(Vec::new());
        };
        let RecordType::List(list) = &entry.record else {
            bail!(RedisError::WrongType);
        };

        let len = i64::try_from(list.len()).unwrap_or(i64::MAX);
        let start = if start < 0 { len + start } else { start };
        let end = if end < 0 { len + end } else { end };
        let start = usize::try_from(start.max(0)).unwrap_or(0);
        let end = usize::try_from(end.min(len - 1)).unwrap_or(0);
        Ok(list.range(start..=end).map(ToOwned::to_owned).collect())
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn llen(&self, key: &str) -> Result<i64> {
        let entries = self.entries.borrow();
        let Some(entry) = entries.get(key) else {
            return Ok(0);
        };
        let RecordType::List(list) = &entry.record else {
            bail!(RedisError::WrongType);
        };
        Ok(i64::try_from(list.len()).unwrap_or(i64::MAX))
    }

    /// # Errors
    /// Returns an error if the glob pattern is invalid.
    pub fn keys(&self, pattern: &str) -> Result<Vec<String>> {
        let pattern = Pattern::new(pattern)?;
        let mut expired = Vec::new();
        let mut matched = Vec::new();

        let mut entries = self.entries.borrow_mut();
        for (key, data) in entries.iter() {
            if data.is_expired() {
                expired.push(key.clone());
            } else if pattern.matches(key) {
                matched.push(key.to_string());
            }
        }
        for key in expired {
            entries.remove(&key);
        }

        Ok(matched)
    }

    #[must_use]
    pub fn type_(&self, key: &str) -> String {
        let entries = self.entries.borrow();
        let Some(entry) = entries.get(key) else {
            return "none".into();
        };
        let type_ = match &entry.record {
            RecordType::String(_) => "string",
            RecordType::Stream(_) => "stream",
            RecordType::List(_) => "list",
            RecordType::SortedSet(_) => "zset",
        };
        type_.into()
    }

    /// # Errors
    /// Returns `WrongType` or an invalid entry ID error.
    pub fn add_stream_entry(
        &self,
        key: &str,
        entry_id: &str,
        values: StreamFields,
    ) -> Result<StreamEntryId> {
        self.with_stream_mut(key, |stream| Ok((stream.xadd(entry_id, values)?, true)))
    }

    /// # Errors
    /// Returns `WrongType` or `KeyNotFound` if the key is missing or not a stream.
    pub fn get_range_stream_entries(
        &self,
        key: &str,
        start: &str,
        end: &str,
    ) -> Result<StreamValue> {
        let start = StreamEntryId::parse_start_range(start)?;
        let end = StreamEntryId::parse_end_range(end)?;

        let entries = self.entries.borrow();
        let entry = entries
            .get(key)
            .ok_or_else(|| anyhow::anyhow!(RedisError::KeyNotFound))?;
        let RecordType::Stream(stream) = &entry.record else {
            bail!(RedisError::WrongType);
        };
        Ok(stream.xrange(start, end, false))
    }

    /// # Errors
    /// Returns `WrongType` if a key holds a non-stream value, or an invalid entry ID error.
    pub async fn get_bulk_stream_entries(
        &self,
        streams: &[(&str, &str)],
        block_option: XReadBlockType,
    ) -> Result<HashMap<String, StreamValue>> {
        let mut res = HashMap::new();
        let (tx, mut rx) = mpsc::channel(streams.len());

        // Scoped so the borrow ends before waiting.
        {
            let mut entries = self.entries.borrow_mut();
            for &(stream_key, start_id) in streams {
                let Some(entry) = entries.get_mut(stream_key) else {
                    continue;
                };
                let RecordType::Stream(stream) = &mut entry.record else {
                    bail!(RedisError::WrongType);
                };
                if start_id == "$" {
                    stream.subscribe(stream.last_entry_id(), tx.clone());
                } else {
                    let start = StreamEntryId::parse_start_range(start_id)?;
                    let range_entries = stream.xrange(start, StreamEntryId::MAX, true);
                    if range_entries.is_empty() {
                        stream.subscribe(start, tx.clone());
                    } else {
                        res.insert(stream_key.to_owned(), range_entries);
                    }
                }
            }
        }

        if block_option == XReadBlockType::NoWait || !res.is_empty() {
            return Ok(res);
        }

        let await_stream_entry = async {
            if let Some((stream_key, entry)) = rx.recv().await {
                res.insert(stream_key, entry);
            }
            res
        };

        match block_option {
            XReadBlockType::Wait(duration) => Ok(time::timeout(duration, await_stream_entry)
                .await
                .unwrap_or_default()),
            XReadBlockType::WaitIndefinitely => Ok(await_stream_entry.await),
            XReadBlockType::NoWait => unreachable!(),
        }
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zadd(&self, key: &str, member: &str, score: f64) -> Result<bool> {
        self.with_record_mut(key, |s: &mut SortedSetRecord| {
            Ok((s.add(member, score), true))
        })
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zcard(&self, key: &str) -> Result<i64> {
        let entries = self.entries.borrow();
        let Some(entry) = entries.get(key) else {
            return Ok(0);
        };
        let RecordType::SortedSet(sorted_set) = &entry.record else {
            bail!(RedisError::WrongType);
        };
        Ok(sorted_set.len())
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zrange(&self, key: &str, start: i64, end: i64) -> Result<Vec<String>> {
        let entries = self.entries.borrow();
        let Some(entry) = entries.get(key) else {
            return Ok(Vec::new());
        };
        let RecordType::SortedSet(sorted_set) = &entry.record else {
            bail!(RedisError::WrongType);
        };
        Ok(sorted_set.range(start, end))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zrank(&self, key: &str, member: &str) -> Result<Option<i64>> {
        let entries = self.entries.borrow();
        let Some(entry) = entries.get(key) else {
            return Ok(None);
        };
        let RecordType::SortedSet(sorted_set) = &entry.record else {
            bail!(RedisError::WrongType);
        };
        Ok(sorted_set.rank(member))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zrem(&self, key: &str, members: &[&str]) -> Result<i64> {
        self.with_record_mut(key, |s: &mut SortedSetRecord| {
            let removed = s.remove(members);
            Ok((removed, removed > 0))
        })
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zscore(&self, key: &str, member: &str) -> Result<Option<f64>> {
        let entries = self.entries.borrow();
        let Some(entry) = entries.get(key) else {
            return Ok(None);
        };
        let RecordType::SortedSet(sorted_set) = &entry.record else {
            bail!(RedisError::WrongType);
        };
        Ok(sorted_set.score(member))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    pub fn geodist(&self, key: &str, member1: &str, member2: &str) -> Result<Option<f64>> {
        let (score1, score2) = {
            let entries = self.entries.borrow();
            let Some(entry) = entries.get(key) else {
                return Ok(None);
            };
            let RecordType::SortedSet(sorted_set) = &entry.record else {
                bail!(RedisError::WrongType);
            };
            (sorted_set.score(member1), sorted_set.score(member2))
        };
        match (score1, score2) {
            (Some(score1), Some(score2)) => {
                let (lat1, lon1) = decode(score1 as u64);
                let (lat2, lon2) = decode(score2 as u64);
                let distance = get_distance(lon1, lat1, lon2, lat2);
                Ok(Some(distance))
            }
            _ => Ok(None),
        }
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    pub fn geopos(&self, key: &str, members: &[&str]) -> Result<Vec<Option<(f64, f64)>>> {
        let entries = self.entries.borrow();
        let Some(entry) = entries.get(key) else {
            return Ok(vec![None; members.len()]);
        };
        let RecordType::SortedSet(sorted_set) = &entry.record else {
            bail!(RedisError::WrongType);
        };
        let positions = members
            .iter()
            .map(|member| {
                sorted_set.score(member).map(|score| {
                    let (latitude, longitude) = decode(score as u64);
                    (latitude, longitude)
                })
            })
            .collect();
        Ok(positions)
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    pub fn geosearch(
        &self,
        key: &str,
        from_lon: f64,
        from_lat: f64,
        radius_m: f64,
    ) -> Result<Vec<String>> {
        let entries = self.entries.borrow();
        let Some(entry) = entries.get(key) else {
            return Ok(Vec::new());
        };
        let RecordType::SortedSet(sorted_set) = &entry.record else {
            bail!(RedisError::WrongType);
        };

        let results = sorted_set
            .members()
            .filter_map(|member| {
                sorted_set.score(member).and_then(|score| {
                    let (lat, lon) = decode(score as u64);
                    let distance = get_distance(from_lon, from_lat, lon, lat);
                    if distance <= radius_m {
                        Some(member.to_owned())
                    } else {
                        None
                    }
                })
            })
            .collect();

        Ok(results)
    }
}

/// Hint that the cache line holding an `Arc`'s reference counts, just
/// before its data at `data`, will be written soon.
#[inline]
fn prefetch_for_write(data: *const u8) {
    // The counts are the two words before the data.
    let counts = data.wrapping_sub(2 * std::mem::size_of::<usize>());
    #[cfg(target_arch = "aarch64")]
    // SAFETY: a prefetch is a hint: it never faults or changes memory.
    unsafe {
        std::arch::asm!("prfm pstl1keep, [{0}]", in(reg) counts, options(nostack, preserves_flags, readonly));
    }
    #[cfg(target_arch = "x86_64")]
    // SAFETY: as above.
    unsafe {
        std::arch::x86_64::_mm_prefetch(counts.cast::<i8>(), std::arch::x86_64::_MM_HINT_T0);
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    let _ = counts;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn with_string_rejects_other_types() {
        let store = Store::default();
        store.rpush("list", &["a"]).unwrap();
        let err = store.with_string("list", |_| ()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "WRONGTYPE Operation against a key holding the wrong kind of value"
        );
        assert!(store.with_string("missing", |rec| rec.is_none()).unwrap());
    }
}
