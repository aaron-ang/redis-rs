use std::{
    borrow::ToOwned,
    cell::{Cell, Ref, RefCell},
    collections::{BTreeMap, HashMap, VecDeque},
    fs, io,
    num::NonZeroU64,
    path::PathBuf,
    rc::Rc,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::SystemTime,
};

use ahash::RandomState;
use anyhow::{bail, Result};
use compact_str::CompactString;
use glob::Pattern;
use tokio::{
    sync::mpsc,
    time::{self, Duration, Instant},
};

use crate::geo::{decode, get_distance};
use crate::types::{RedisError, XReadBlockType};

use super::lazy_free::{LazyFree, LAZYFREE_THRESHOLD};
use super::list::ListRecord;
use super::rdb;
use super::sorted_set::SortedSetRecord;
use super::stream::{StreamEntryId, StreamFields, StreamRecord, StreamValue};

/// A stored value. Every variant is behind an `Arc`, so a snapshot (see
/// [`Store::snapshot`]) copies a pointer per key instead of the data. The
/// containers are copy-on-write: a write to one that a snapshot still
/// shares clones it first (see `ValueVariant::from_value_mut`). A list is
/// chunked, so its clone shares all but the chunks written; a sorted set or
/// stream is cloned whole. The `Arc`s also keep map buckets, which mostly
/// hold strings, one cache line.
#[derive(Clone)]
pub enum Value {
    /// Shared so replies can send it without copying.
    String(Arc<[u8]>),
    Stream(Arc<StreamRecord>),
    List(Arc<ListRecord>),
    SortedSet(Arc<SortedSetRecord>),
}

#[derive(Clone)]
pub struct Entry {
    pub(super) value: Value,
    /// Unix milliseconds, the resolution Redis keeps. Half the size of an
    /// `Option<SystemTime>`, which keeps map buckets small.
    pub(super) expiry: Option<NonZeroU64>,
}

impl Entry {
    pub fn new(value: Value, expiry: Option<SystemTime>) -> Self {
        Entry {
            value,
            expiry: expiry.map(unix_millis),
        }
    }

    pub(super) fn new_stream() -> Self {
        Entry {
            value: Value::Stream(Arc::new(StreamRecord::new())),
            expiry: None,
        }
    }

    pub(super) fn new_sorted_set() -> Self {
        Entry {
            value: Value::SortedSet(Arc::new(SortedSetRecord::new())),
            expiry: None,
        }
    }

    pub(super) fn is_expired(&self) -> bool {
        let Some(expiry) = self.expiry else {
            return false;
        };
        expiry.get() < unix_millis(SystemTime::now()).get()
    }
}

/// Add 1 to the decimal integer in `value`.
fn incr(value: &mut Arc<[u8]>) -> Result<i64> {
    let n = std::str::from_utf8(value)
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .and_then(|n| n.checked_add(1))
        .ok_or(RedisError::InvalidInteger)?;
    *value = Arc::from(itoa::Buffer::new().format(n).as_bytes());
    Ok(n)
}

/// `time` in Unix milliseconds. Times before 1970 become 1 ms, which has
/// already passed.
fn unix_millis(time: SystemTime) -> NonZeroU64 {
    let millis = time
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    NonZeroU64::new(millis).unwrap_or(NonZeroU64::MIN)
}

/// Store key. Keys up to 24 bytes live inline in the map bucket, so a lookup
/// compares them without chasing a pointer to a separate heap allocation.
pub(super) type Key = CompactString;

type Map<K, V> = HashMap<K, V, RandomState>;
/// Wakes a blocked `XREAD`, which then reads the store again. A wake-up
/// carries no entry, since the stream may change before the reader runs.
type StreamSender = mpsc::Sender<()>;
/// Blocked `BLPOP`s on one key, by the ID of each, oldest first.
type ListWaiters = VecDeque<(u64, mpsc::Sender<String>)>;

/// One key's blocked `XREAD`s, by the ID of each read, so a read that ends
/// removes its own without scanning the others. IDs increase, so the map
/// keeps the order the reads blocked in.
type StreamWaiters = BTreeMap<u64, (StreamEntryId, StreamSender)>;

/// The keyspace at one moment (see [`Store::snapshot`]). It shares its
/// values with the store, and is `Send`, so it can be encoded on another
/// thread while the command thread goes on serving clients, as Redis'
/// forked child writes its snapshot. Values freed by dropping it are freed
/// on the thread that drops it.
pub struct Snapshot(Vec<(Key, Entry)>);

impl Snapshot {
    /// The snapshot as an RDB file. It takes time in proportion to the
    /// data, so a leader runs it off the command thread. Each value is let
    /// go once written, so a later write to it need not copy it. Setting
    /// `cancelled` stops it between keys and lets go of the rest.
    ///
    /// # Errors
    /// Returns an error if a stream ID does not fit the RDB format, or if
    /// it was cancelled.
    pub fn into_rdb(self, cancelled: &AtomicBool) -> Result<Vec<u8>> {
        let mut rdb = Vec::new();
        let entries = self
            .0
            .into_iter()
            .take_while(|_| !cancelled.load(Ordering::Relaxed));
        rdb::save(&mut rdb, entries)?;
        if cancelled.load(Ordering::Relaxed) {
            bail!("Snapshot cancelled");
        }
        Ok(rdb)
    }
}

/// How expired keys are treated, as in Redis.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ExpiryMode {
    /// A leader: an expired key is dropped when accessed, and the leader
    /// propagates a `DEL` for it (see [`Store::take_expired`]).
    #[default]
    Drop,
    /// A replica serving clients: an expired key reads as missing, but
    /// stays until the leader's `DEL`, so later writes from the leader
    /// find it as the leader did.
    Hide,
    /// Applying the leader's stream or loading the AOF: keys never expire,
    /// so writes apply as they did on the leader.
    Ignore,
}

/// The registrations of one blocked `BLPOP`, removed when it ends.
struct ListWait<'a> {
    store: &'a Store,
    keys: Vec<String>,
    id: u64,
    tx: mpsc::Sender<String>,
    rx: mpsc::Receiver<String>,
}

impl<'a> ListWait<'a> {
    /// Queue a new waiter at the back of every key in `keys`.
    fn register(store: &'a Store, keys: &[&str]) -> Self {
        let id = store.next_list_wait.get();
        store.next_list_wait.set(id + 1);
        let (tx, rx) = mpsc::channel(1);
        let mut waiters = store.list_waiters.borrow_mut();
        for &key in keys {
            waiters
                .entry(key.to_owned())
                .or_default()
                .push_back((id, tx.clone()));
        }
        let keys = keys.iter().map(|&key| key.to_owned()).collect();
        Self {
            store,
            keys,
            id,
            tx,
            rx,
        }
    }

    /// Put the waiter back in the queue of `key`, whose wake-up took it
    /// out, at its own place: ahead of the waiters that came after it.
    fn requeue(&self, key: String) {
        let mut waiters = self.store.list_waiters.borrow_mut();
        let queue = waiters.entry(key).or_default();
        let at = queue.partition_point(|&(other, _)| other < self.id);
        queue.insert(at, (self.id, self.tx.clone()));
    }
}

impl Drop for ListWait<'_> {
    fn drop(&mut self) {
        {
            let mut waiters = self.store.list_waiters.borrow_mut();
            for key in &self.keys {
                if let Some(queue) = waiters.get_mut(key) {
                    // Ordered by ID, so its entries (more than one if the key
                    // was named twice) are found without a scan.
                    let start = queue.partition_point(|&(id, _)| id < self.id);
                    let end = queue.partition_point(|&(id, _)| id <= self.id);
                    queue.drain(start..end);
                    if queue.is_empty() {
                        waiters.remove(key);
                    }
                }
            }
        }
        // Dropped with a wake-up it never ran for: the next waiter on that
        // key gets it instead, if the key still holds an element.
        if let Ok(key) = self.rx.try_recv() {
            if self.store.list_len(&key) > 0 {
                self.store.wake_list_waiters(&key, 1);
            }
        }
    }
}

/// The waiters one blocked `XREAD` registered, removed when it ends.
struct StreamWait<'a> {
    store: &'a Store,
    keys: Vec<String>,
    id: u64,
}

impl<'a> StreamWait<'a> {
    fn register(store: &'a Store, pending: &Map<&str, StreamEntryId>, tx: &StreamSender) -> Self {
        let id = store.next_stream_wait.get();
        store.next_stream_wait.set(id + 1);
        let mut waiters = store.stream_waiters.borrow_mut();
        for (&key, &start) in pending {
            waiters
                .entry(key.to_owned())
                .or_default()
                .insert(id, (start, tx.clone()));
        }
        let keys = pending.keys().map(|&key| key.to_owned()).collect();
        Self { store, keys, id }
    }
}

impl Drop for StreamWait<'_> {
    fn drop(&mut self) {
        let mut waiters = self.store.stream_waiters.borrow_mut();
        for key in &self.keys {
            if let Some(list) = waiters.get_mut(key) {
                list.remove(&self.id);
                if list.is_empty() {
                    waiters.remove(key);
                }
            }
        }
    }
}

/// The keyspace. It is owned by one thread, so the maps need no locks; a
/// borrow must never be held across an `.await`.
#[derive(Default)]
pub struct Store {
    pub(super) entries: RefCell<Map<Key, Entry>>,
    /// Each blocked `BLPOP` holds one channel, with a sender on every key
    /// it waits on; a full channel marks a waiter already woken. A wake-up
    /// carries the key it is for. Each queue is ordered by the ID of the
    /// `BLPOP`, oldest first.
    list_waiters: RefCell<Map<String, ListWaiters>>,
    /// The ID of the next blocked `BLPOP`.
    next_list_wait: Cell<u64>,
    /// Blocked `XREAD`s, by key rather than by stream, so a reader waiting
    /// on a missing, deleted or expired stream wakes once it is created.
    /// Each waits for an entry after its ID.
    stream_waiters: RefCell<Map<String, StreamWaiters>>,
    /// The ID of the next blocked `XREAD`.
    next_stream_wait: Cell<u64>,
    watchers: RefCell<Map<String, Vec<Rc<Cell<bool>>>>>,
    /// Keys dropped on access because they had expired, not yet taken by
    /// [`Store::take_expired`].
    expired: RefCell<Vec<String>>,
    expiry_mode: Cell<ExpiryMode>,
    /// Drops large removed values off the command thread. Declared last, so
    /// it drops after the maps and its thread has nothing left to wait for.
    lazy_free: LazyFree,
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
    pub fn new_with_entries(entries: HashMap<String, Entry>) -> Self {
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
        let old = std::mem::replace(
            &mut *self.entries.borrow_mut(),
            entries
                .into_iter()
                .map(|(key, data)| (Key::from(key), data))
                .collect(),
        );
        self.free_entries(old);
        for flag in self.watchers.borrow().values().flatten() {
            flag.set(true);
        }
        self.wake_loaded_waiters();
        Ok(())
    }

    /// Wake readers blocked on keys a snapshot just loaded, as Redis'
    /// `dbAdd` signals each key it loads as ready.
    fn wake_loaded_waiters(&self) {
        let lists: Vec<String> = self.list_waiters.borrow().keys().cloned().collect();
        for key in lists {
            let len = self.list_len(&key);
            self.wake_list_waiters(&key, len);
        }
        // The woken reader reads every key it waits on again, and drops its
        // registrations once it returns, as after `notify_stream_waiters`.
        for (key, list) in self.stream_waiters.borrow().iter() {
            let Some(entry) = self.live(key) else {
                continue;
            };
            let Value::Stream(stream) = &entry.value else {
                continue;
            };
            let last = stream.last_entry_id();
            if stream.len() == 0 {
                continue;
            }
            for (after, tx) in list.values() {
                if *after < last {
                    let _ = tx.try_send(());
                }
            }
        }
    }

    /// The whole dataset as it is now, as a leader sends on a full resync.
    /// It copies a key and a pointer per entry, not the values, so it is
    /// cheap enough to take on the command thread; writes after it leave it
    /// unchanged. Expired keys are kept with their expiry, for the replica
    /// to drop when the leader's `DEL` arrives.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        Snapshot(
            self.entries
                .borrow()
                .iter()
                .map(|(key, entry)| (key.clone(), entry.clone()))
                .collect(),
        )
    }

    #[must_use]
    pub fn to_shared(self) -> Rc<Self> {
        Rc::new(self)
    }

    /// The length of the list at `key`, or 0 if it holds no list.
    fn list_len(&self, key: &str) -> usize {
        match self.live(key).as_deref() {
            Some(Entry {
                value: Value::List(list),
                ..
            }) => list.len(),
            _ => 0,
        }
    }

    /// Wake up to `count` `BLPOP`s waiting on `key`, oldest first: one per
    /// element a push added, or per element a snapshot loaded. A waiter
    /// that another key already woke is skipped, so it does not use up a
    /// wake-up meant for the next one. Waking only for new elements leaves
    /// the rest in line, rather than waking ones that find nothing and
    /// wait again at the back.
    fn wake_list_waiters(&self, key: &str, count: usize) {
        let mut waiters = self.list_waiters.borrow_mut();
        let Some(queue) = waiters.get_mut(key) else {
            return;
        };
        let mut woken = 0;
        let mut i = 0;
        while woken < count && i < queue.len() {
            // Woken by another key and not run yet: it keeps its place here
            // in case that key no longer serves it.
            if queue[i].1.capacity() == 0 {
                i += 1;
            } else if queue[i].1.try_send(key.to_owned()).is_ok() {
                queue.remove(i);
                woken += 1;
            } else {
                // Closed: a wait that ended without removing itself.
                queue.remove(i);
            }
        }
        if queue.is_empty() {
            waiters.remove(key);
        }
    }

    pub fn add_watcher(&self, key: &str, flag: Rc<Cell<bool>>) {
        // A key that had already expired cannot change under the watch by
        // being dropped, so drop it first, as Redis does.
        self.expire_if_needed(key);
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

    /// Set how expired keys are treated, and return the previous mode.
    pub fn set_expiry_mode(&self, mode: ExpiryMode) -> ExpiryMode {
        self.expiry_mode.replace(mode)
    }

    pub(super) fn expiry_mode(&self) -> ExpiryMode {
        self.expiry_mode.get()
    }

    /// Whether `entry` counts as expired in the current mode.
    pub(super) fn expired(&self, entry: &Entry) -> bool {
        self.expiry_mode.get() != ExpiryMode::Ignore && entry.is_expired()
    }

    /// Record that `key` was dropped because it had expired.
    pub(super) fn expired_dropped(&self, key: &str) {
        self.notify_watchers(key);
        self.expired.borrow_mut().push(key.to_owned());
    }

    /// Whether `key` holds an entry that has expired. Only a leader
    /// (`ExpiryMode::Drop`) removes it; a replica hides it until the
    /// leader's `DEL`.
    fn expire_if_needed(&self, key: &str) -> bool {
        let expired = self
            .entries
            .borrow()
            .get(key)
            .is_some_and(|entry| self.expired(entry));
        if expired && self.expiry_mode.get() == ExpiryMode::Drop {
            let entry = self.entries.borrow_mut().remove(key);
            if let Some(entry) = entry {
                self.free_value(entry.value);
            }
            self.expired_dropped(key);
        }
        expired
    }

    /// The entry at `key`, or `None` if it is absent or has expired.
    fn live(&self, key: &str) -> Option<Ref<'_, Entry>> {
        if self.expire_if_needed(key) {
            return None;
        }
        Ref::filter_map(self.entries.borrow(), |entries| entries.get(key)).ok()
    }

    /// The keys dropped on access because they had expired, since the last
    /// call. As in Redis, a leader propagates a `DEL` for each, so that a
    /// replica or a replayed AOF, whose clock differs, drops them too.
    pub fn take_expired(&self) -> Vec<String> {
        std::mem::take(&mut *self.expired.borrow_mut())
    }

    /// `DEL`: remove `keys`, and return how many existed and had not
    /// expired.
    pub fn del(&self, keys: &[&str]) -> usize {
        let mut removed = 0;
        for key in keys {
            let entry = self.entries.borrow_mut().remove(*key);
            if let Some(entry) = entry {
                self.notify_watchers(key);
                if !self.expired(&entry) {
                    removed += 1;
                }
                self.free_value(entry.value);
            }
        }
        removed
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

    /// Remove every key, freeing them before returning, as `FLUSHALL SYNC`
    /// does. It does not wait for values already queued for the background
    /// thread. As in Redis, watchers of keys that existed count as modified.
    pub fn flushall(&self) {
        drop(self.empty());
    }

    /// Remove every key and free them in the background, as `FLUSHALL
    /// ASYNC` does. The keyspace is empty as soon as this returns.
    pub fn flushall_async(&self) {
        let emptied = self.empty();
        self.free_entries(emptied);
    }

    /// Swap in an empty keyspace, mark watchers of keys that existed as
    /// modified, and return the old keyspace for the caller to free.
    fn empty(&self) -> Map<Key, Entry> {
        let emptied = std::mem::take(&mut *self.entries.borrow_mut());
        for (key, flags) in self.watchers.borrow().iter() {
            if emptied.contains_key(key.as_str()) {
                for flag in flags {
                    flag.set(true);
                }
            }
        }
        emptied
    }

    /// Drop `value`, which has left the keyspace, in the background if it
    /// is large. Redis does the same for deleted, overwritten and expired
    /// keys when lazy freeing is on.
    pub(super) fn free_value(&self, value: Value) {
        self.lazy_free.free_value(value);
    }

    /// Drop a whole keyspace that has been swapped out. A large one goes to
    /// the background as one piece, like Redis' `emptyDbAsync`; a small one
    /// is freed entry by entry, so only its large values leave the thread.
    fn free_entries(&self, entries: Map<Key, Entry>) {
        if entries.len() > LAZYFREE_THRESHOLD {
            self.lazy_free.free(entries);
        } else {
            for (_, entry) in entries {
                self.free_value(entry.value);
            }
        }
    }

    /// Bring the entries for `keys`, and the counters of the strings they
    /// hold, into cache before a batch of reads runs. The lookups here are
    /// independent, so the CPU overlaps their memory accesses; done one
    /// command at a time, each miss would wait for the last.
    pub fn prefetch_strings<'a>(&self, keys: impl IntoIterator<Item = &'a str>) {
        let entries = self.entries.borrow();
        for key in keys {
            if let Some(Entry {
                value: Value::String(value),
                ..
            }) = entries.get(key)
            {
                // Reading the value takes its reference count, a write.
                prefetch_for_write(Arc::as_ptr(value).cast::<u8>());
            }
        }
    }

    /// Run `f` on the string at `key`, or on `None` if the key is missing.
    /// `f` must not touch the store.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds another type.
    pub fn with_string<R>(&self, key: &str, f: impl FnOnce(Option<&Arc<[u8]>>) -> R) -> Result<R> {
        let Some(entry) = self.live(key) else {
            return Ok(f(None));
        };
        match &entry.value {
            Value::String(rec) => Ok(f(Some(rec))),
            _ => bail!(RedisError::WrongType),
        }
    }

    pub fn set(&self, key: &str, value: Arc<[u8]>, expiry: Option<SystemTime>) {
        self.notify_watchers(key);
        let old = self
            .entries
            .borrow_mut()
            .insert(Key::from(key), Entry::new(Value::String(value), expiry));
        if let Some(old) = old {
            self.free_value(old.value);
        }
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-string value.
    pub fn incr(&self, key: &str) -> Result<i64> {
        self.with_value_mut(key, |value: &mut Arc<[u8]>| Ok((incr(value)?, true)))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn rpush(&self, key: &str, elements: &[&str]) -> Result<i64> {
        let len = self.with_value_mut(key, |list: &mut ListRecord| {
            for element in elements {
                list.push_back(element.to_string());
            }
            Ok((list.len(), true))
        })?;
        self.wake_list_waiters(key, elements.len());
        Ok(i64::try_from(len).unwrap_or(i64::MAX))
    }

    /// Pop from the first non-empty list of `keys`, waiting up to `timeout`
    /// seconds (0 waits forever). `before_wait` runs before each wait, so
    /// the caller can propagate keys dropped on expiry by the lookup.
    ///
    /// # Errors
    /// Returns `WrongType` if any key holds a non-list value, or the error
    /// of `before_wait`.
    pub async fn blpop(
        &self,
        keys: &[&str],
        timeout: f64,
        mut before_wait: impl FnMut() -> Result<()>,
    ) -> Result<Option<(String, String)>> {
        let deadline = if timeout > 0.0 {
            Some(Instant::now() + Duration::from_secs_f64(timeout))
        } else {
            None
        };

        // One registration for the whole wait, so the waiter keeps its
        // place in each key's queue across wake-ups that find nothing.
        let mut wait: Option<ListWait> = None;
        // The key whose push woke this waiter, if any.
        let mut woken_by: Option<String> = None;
        loop {
            // A waiter woken by a push takes from that key first, as Redis
            // serves a blocked client from the key that became ready, so it
            // does not take an element whose wake-up went to someone else.
            // A key that no longer holds a list falls back to the scan.
            let mut found = None;
            if let Some(by) = &woken_by {
                found = self.pop_first(&[by]).unwrap_or(None);
            }
            if found.is_none() {
                found = self.pop_first(keys)?;
            }
            if found.is_some() {
                return Ok(found);
            }

            before_wait()?;
            let wait = match (&mut wait, woken_by.take()) {
                (Some(wait), Some(by)) => {
                    // The element was gone by the time it ran.
                    wait.requeue(by);
                    wait
                }
                (Some(wait), None) => wait,
                (None, _) => wait.insert(ListWait::register(self, keys)),
            };

            woken_by = match deadline {
                None => wait.rx.recv().await,
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return Ok(None);
                    }
                    match time::timeout(deadline - now, wait.rx.recv()).await {
                        // Woken, but run only after its deadline, possibly
                        // ahead of an older waiter woken by the same push.
                        // It times out and leaves the wake-up unread, so
                        // the guard passes it on.
                        Ok(Some(by)) if Instant::now() >= deadline => {
                            let _ = wait.tx.try_send(by);
                            return Ok(None);
                        }
                        Ok(by) => by,
                        Err(_) => return Ok(None),
                    }
                }
            };
        }
    }

    /// Pop from the first non-empty list of `keys`, in order.
    fn pop_first(&self, keys: &[&str]) -> Result<Option<(String, String)>> {
        for &key in keys {
            let popped = self.with_value_get_mut(key, |list: &mut ListRecord| {
                let popped = list.pop_front();
                let changed = popped.is_some();
                Ok((popped, changed))
            })?;
            if let Some(val) = popped {
                return Ok(Some((key.to_owned(), val)));
            }
        }
        Ok(None)
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn lpop(&self, key: &str, count: usize) -> Result<Vec<String>> {
        self.with_value_get_mut(key, |list: &mut ListRecord| {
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
        let len = self.with_value_mut(key, |list: &mut ListRecord| {
            for element in elements {
                list.push_front(element.to_string());
            }
            Ok((list.len(), true))
        })?;
        self.wake_list_waiters(key, elements.len());
        Ok(i64::try_from(len).unwrap_or(i64::MAX))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn lrange(&self, key: &str, start: i64, end: i64) -> Result<Vec<String>> {
        let Some(entry) = self.live(key) else {
            return Ok(Vec::new());
        };
        let Value::List(list) = &entry.value else {
            bail!(RedisError::WrongType);
        };

        let len = i64::try_from(list.len()).unwrap_or(i64::MAX);
        let start = if start < 0 { len + start } else { start }.max(0);
        let end = if end < 0 { len + end } else { end }.min(len - 1);
        if start > end {
            return Ok(Vec::new());
        }
        // Both are now within `0..len`, so the conversions cannot fail.
        let (start, end) = (
            usize::try_from(start).unwrap_or_default(),
            usize::try_from(end).unwrap_or_default(),
        );
        Ok(list.range(start, end))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn llen(&self, key: &str) -> Result<i64> {
        let Some(entry) = self.live(key) else {
            return Ok(0);
        };
        let Value::List(list) = &entry.value else {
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
        let drop_expired = self.expiry_mode.get() == ExpiryMode::Drop;
        for (key, data) in entries.iter() {
            if self.expired(data) {
                if drop_expired {
                    expired.push(key.clone());
                }
            } else if pattern.matches(key) {
                matched.push(key.to_string());
            }
        }
        for key in &expired {
            if let Some(entry) = entries.remove(key) {
                self.free_value(entry.value);
            }
        }
        drop(entries);
        for key in &expired {
            self.expired_dropped(key);
        }

        Ok(matched)
    }

    #[must_use]
    pub fn type_(&self, key: &str) -> String {
        let Some(entry) = self.live(key) else {
            return "none".into();
        };
        let type_ = match &entry.value {
            Value::String(_) => "string",
            Value::Stream(_) => "stream",
            Value::List(_) => "list",
            Value::SortedSet(_) => "zset",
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
        let id = self.with_value_mut(key, |stream: &mut StreamRecord| {
            Ok((stream.xadd(entry_id, values)?, true))
        })?;
        // A replica may append the leader's entry to a stream that expired
        // here but whose `DEL` has not arrived, or the stream may expire
        // before a woken reader runs. Either way the reader reads again,
        // finds the stream missing, and keeps waiting.
        self.notify_stream_waiters(key, id);
        Ok(id)
    }

    /// Wake every `XREAD` on `key` waiting for an entry after its start,
    /// now that `id` is the last. Each stays registered until its read
    /// ends, since what it reads when it runs may still be nothing.
    fn notify_stream_waiters(&self, key: &str, id: StreamEntryId) {
        let waiters = self.stream_waiters.borrow();
        let Some(list) = waiters.get(key) else {
            return;
        };
        for (after, tx) in list.values() {
            if *after < id {
                // A full channel holds a wake-up the reader has not run
                // for yet, and one read serves both.
                let _ = tx.try_send(());
            }
        }
    }

    /// The entries of the stream at `key` after `start`, or `None` if the
    /// key is absent or has expired.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-stream value.
    fn stream_entries_after(&self, key: &str, start: StreamEntryId) -> Result<Option<StreamValue>> {
        let Some(entry) = self.live(key) else {
            return Ok(None);
        };
        let Value::Stream(stream) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(Some(stream.xrange(start, StreamEntryId::MAX, true)))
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

        let entry = self
            .live(key)
            .ok_or_else(|| anyhow::anyhow!(RedisError::KeyNotFound))?;
        let Value::Stream(stream) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(stream.xrange(start, end, false))
    }

    /// The entries of each `(key, start)` in `streams` after its start, in
    /// argument order, leaving out streams with none. A key named twice
    /// answers once per start, as in Redis.
    ///
    /// `before_wait` runs each time the read is about to block, so the
    /// caller can propagate keys found expired meanwhile.
    ///
    /// # Errors
    /// Returns `WrongType` if a key holds a non-stream value, an invalid
    /// entry ID error, or what `before_wait` returns.
    pub async fn get_bulk_stream_entries<'k>(
        &self,
        streams: &[(&'k str, &str)],
        block_option: XReadBlockType,
        mut before_wait: impl FnMut() -> Result<()>,
    ) -> Result<Vec<(&'k str, StreamValue)>> {
        let mut res = Vec::new();
        let wait = block_option != XReadBlockType::NoWait;

        // `$` resolves once, at the call, so a woken read starts from the IDs
        // the call saw.
        let mut starts = Vec::with_capacity(streams.len());
        let mut pending: Map<&str, StreamEntryId> = Map::default();
        for &(key, start_id) in streams {
            // An expired stream reads as missing, like one never created.
            let start = if start_id == "$" {
                match self.live(key).as_deref() {
                    Some(Entry {
                        value: Value::Stream(stream),
                        ..
                    }) => stream.last_entry_id(),
                    Some(_) => bail!(RedisError::WrongType),
                    None => StreamEntryId::default(),
                }
            } else {
                StreamEntryId::parse_start_range(start_id)?
            };
            starts.push((key, start));
            match self.stream_entries_after(key, start)? {
                Some(found) if !found.is_empty() => {
                    res.push((key, found));
                }
                // A key named twice waits for an entry after the lower start.
                _ if wait => {
                    pending
                        .entry(key)
                        .and_modify(|after| *after = (*after).min(start))
                        .or_insert(start);
                }
                _ => {}
            }
        }

        if !wait || !res.is_empty() {
            return Ok(res);
        }
        let (tx, mut rx) = mpsc::channel(1);
        // Removed again however the read ends: served, timed out, or dropped.
        let _waiting = StreamWait::register(self, &pending, &tx);

        // As in Redis, a woken reader runs its read again rather than take
        // the entry that woke it: by the time it runs, the stream may have
        // expired, been deleted, or grown. If nothing is visible, it waits
        // again, for what is left of its timeout.
        let serve = async {
            before_wait()?;
            while rx.recv().await.is_some() {
                for &(key, start) in &starts {
                    // A key that no longer holds a stream does not serve
                    // the reader, which stays blocked, as in Redis.
                    if let Ok(Some(found)) = self.stream_entries_after(key, start) {
                        if !found.is_empty() {
                            res.push((key, found));
                        }
                    }
                }
                if !res.is_empty() {
                    break;
                }
                before_wait()?;
            }
            Ok(res)
        };

        match block_option {
            XReadBlockType::Wait(duration) => time::timeout(duration, serve)
                .await
                .unwrap_or_else(|_| Ok(Vec::new())),
            XReadBlockType::WaitIndefinitely => serve.await,
            XReadBlockType::NoWait => unreachable!(),
        }
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zadd(&self, key: &str, members: &[(f64, &str)]) -> Result<i64> {
        // One lookup for every member, so the key cannot expire midway.
        self.with_value_mut(key, |s: &mut SortedSetRecord| {
            let added = members
                .iter()
                .filter(|&&(score, member)| s.add(member, score))
                .count();
            Ok((i64::try_from(added)?, true))
        })
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zcard(&self, key: &str) -> Result<i64> {
        let Some(entry) = self.live(key) else {
            return Ok(0);
        };
        let Value::SortedSet(sorted_set) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(sorted_set.len())
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zrange(&self, key: &str, start: i64, end: i64) -> Result<Vec<String>> {
        let Some(entry) = self.live(key) else {
            return Ok(Vec::new());
        };
        let Value::SortedSet(sorted_set) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(sorted_set.range(start, end))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zrank(&self, key: &str, member: &str) -> Result<Option<i64>> {
        let Some(entry) = self.live(key) else {
            return Ok(None);
        };
        let Value::SortedSet(sorted_set) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(sorted_set.rank(member))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zrem(&self, key: &str, members: &[&str]) -> Result<i64> {
        // Removing nothing must not copy a set that a snapshot shares.
        if let Some(Entry {
            value: Value::SortedSet(set),
            ..
        }) = self.live(key).as_deref()
        {
            if members.iter().all(|member| set.score(member).is_none()) {
                return Ok(0);
            }
        }
        self.with_value_get_mut(key, |s: &mut SortedSetRecord| {
            let removed = s.remove(members);
            Ok((removed, removed > 0))
        })
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zscore(&self, key: &str, member: &str) -> Result<Option<f64>> {
        let Some(entry) = self.live(key) else {
            return Ok(None);
        };
        let Value::SortedSet(sorted_set) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(sorted_set.score(member))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    pub fn geodist(&self, key: &str, member1: &str, member2: &str) -> Result<Option<f64>> {
        let (score1, score2) = {
            let Some(entry) = self.live(key) else {
                return Ok(None);
            };
            let Value::SortedSet(sorted_set) = &entry.value else {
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
        let Some(entry) = self.live(key) else {
            return Ok(vec![None; members.len()]);
        };
        let Value::SortedSet(sorted_set) = &entry.value else {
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
        let Some(entry) = self.live(key) else {
            return Ok(Vec::new());
        };
        let Value::SortedSet(sorted_set) = &entry.value else {
            bail!(RedisError::WrongType);
        };

        let results = sorted_set
            .entries()
            .filter_map(|(member, score)| {
                let (lat, lon) = decode(score as u64);
                let distance = get_distance(from_lon, from_lat, lon, lat);
                (distance <= radius_m).then(|| member.to_owned())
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
    fn xadd_rejects_other_types() {
        let store = Store::default();
        store.set("s", Arc::from(&b"v"[..]), None);
        let err = store.add_stream_entry("s", "1-1", vec![("f".into(), "v".into())]);
        assert!(err.unwrap_err().to_string().starts_with("WRONGTYPE"));
        assert_eq!(store.type_("s"), "string");
    }

    #[test]
    fn failed_xadd_does_not_create_the_key() {
        let store = Store::default();
        let err = store.add_stream_entry("s", "0-0", vec![("f".into(), "v".into())]);
        assert!(err.is_err());
        assert_eq!(store.type_("s"), "none");
    }

    #[test]
    fn zrem_on_a_missing_key_does_not_create_it() {
        let store = Store::default();
        assert_eq!(store.zrem("z", &["m"]).unwrap(), 0);
        assert_eq!(store.type_("z"), "none");
    }

    #[test]
    fn writes_treat_expired_keys_as_missing() {
        let store = Store::default();
        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        store.set("k", Arc::from(&b"v"[..]), past);
        assert_eq!(store.rpush("k", &["a"]).unwrap(), 1);
        assert_eq!(store.type_("k"), "list");

        store.set("k", Arc::from(&b"v"[..]), past);
        assert_eq!(store.lpop("k", 1).unwrap(), Vec::<String>::new());
    }

    #[test]
    fn dropping_an_expired_key_notifies_watchers() {
        let store = Store::default();
        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        let watch = |key| {
            let flag = Rc::new(Cell::new(false));
            store.add_watcher(key, Rc::clone(&flag));
            flag
        };

        // Each key expires after its watch starts.
        for key in ["popped", "failed", "read"] {
            store.set(key, Arc::from(&b"v"[..]), None);
        }
        let (popped, failed, read) = (watch("popped"), watch("failed"), watch("read"));
        for key in ["popped", "failed", "read"] {
            store.entries.borrow_mut().get_mut(key).unwrap().expiry =
                Entry::new(Value::List(Arc::default()), past).expiry;
        }

        assert_eq!(store.lpop("popped", 1).unwrap(), Vec::<String>::new());
        assert!(popped.get());
        assert!(store.add_stream_entry("failed", "0-0", vec![]).is_err());
        assert!(failed.get());
        assert!(store.with_string("read", |v| v.is_none()).unwrap());
        assert!(read.get());

        let missing = watch("missing");
        assert_eq!(store.lpop("missing", 1).unwrap(), Vec::<String>::new());
        assert!(!missing.get());

        // A key that had expired before the watch changes nothing when dropped.
        store.set("stale", Arc::from(&b"v"[..]), past);
        let stale = watch("stale");
        assert!(store.with_string("stale", |v| v.is_none()).unwrap());
        assert!(!stale.get());
    }

    #[tokio::test]
    async fn blpop_runs_before_wait_again_after_a_wake_up() {
        let store = Rc::new(Store::default());
        let waits = Rc::new(Cell::new(0));
        tokio::task::LocalSet::new()
            .run_until(async {
                let blocked = tokio::task::spawn_local({
                    let (store, waits) = (Rc::clone(&store), Rc::clone(&waits));
                    async move {
                        store
                            .blpop(&["k"], 0.0, || {
                                waits.set(waits.get() + 1);
                                Ok(())
                            })
                            .await
                    }
                });
                tokio::task::yield_now().await;
                assert_eq!(waits.get(), 1);

                // Wake the waiter, but leave it an expired key to find.
                store.rpush("k", &["v"]).unwrap();
                let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
                store.set("k", Arc::from(&b"v"[..]), past);
                tokio::task::yield_now().await;
                assert_eq!(waits.get(), 2);
                assert_eq!(store.take_expired(), ["k"]);
                blocked.abort();
            })
            .await;
    }

    #[tokio::test]
    async fn xread_runs_before_wait_again_after_a_wake_up() {
        let store = Rc::new(Store::default());
        let waits = Rc::new(Cell::new(0));
        tokio::task::LocalSet::new()
            .run_until(async {
                let blocked = tokio::task::spawn_local({
                    let (store, waits) = (Rc::clone(&store), Rc::clone(&waits));
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[("s", "$")],
                                XReadBlockType::WaitIndefinitely,
                                || {
                                    waits.set(waits.get() + 1);
                                    Ok(())
                                },
                            )
                            .await
                    }
                });
                tokio::task::yield_now().await;
                assert_eq!(waits.get(), 1);

                // Wake the reader, but leave it an expired key to find.
                store.add_stream_entry("s", "1-1", vec![]).unwrap();
                let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
                store.set("s", Arc::from(&b"v"[..]), past);
                tokio::task::yield_now().await;
                assert_eq!(waits.get(), 2);
                assert_eq!(store.take_expired(), ["s"]);
                blocked.abort();
            })
            .await;
    }

    /// Start a `BLPOP` on `keys` that waits forever, and return once it
    /// has registered and blocked.
    async fn blocked_pop(
        store: &Rc<Store>,
        keys: &'static [&'static str],
    ) -> tokio::task::JoinHandle<Option<(String, String)>> {
        let waiting = Rc::new(Cell::new(false));
        let handle = tokio::task::spawn_local({
            let (store, waiting) = (Rc::clone(store), Rc::clone(&waiting));
            async move {
                store
                    .blpop(keys, 0.0, || {
                        waiting.set(true);
                        Ok(())
                    })
                    .await
                    .unwrap()
            }
        });
        // Registration follows `before_wait` with no await between them.
        while !waiting.get() {
            tokio::task::yield_now().await;
        }
        handle
    }

    async fn popped(handle: tokio::task::JoinHandle<Option<(String, String)>>) -> (String, String) {
        tokio::time::timeout(std::time::Duration::from_secs(1), handle)
            .await
            .expect("BLPOP still blocked")
            .unwrap()
            .unwrap()
    }

    /// Pushes to two keys before any waiter runs, as in a transaction: the
    /// waiter on both keys must not use up the wake-up of the second key.
    #[tokio::test]
    async fn a_waiter_woken_by_one_key_leaves_the_next_to_others() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let both = blocked_pop(&store, &["k1", "k2"]).await;
                let second = blocked_pop(&store, &["k2"]).await;
                store.rpush("k1", &["a"]).unwrap();
                store.rpush("k2", &["b"]).unwrap();
                assert_eq!(popped(both).await, ("k1".to_owned(), "a".to_owned()));
                assert_eq!(popped(second).await, ("k2".to_owned(), "b".to_owned()));
            })
            .await;
    }

    /// One push of several elements serves as many waiters.
    #[tokio::test]
    async fn a_push_of_several_elements_wakes_as_many_waiters() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let first = blocked_pop(&store, &["k"]).await;
                let second = blocked_pop(&store, &["k"]).await;
                store.rpush("k", &["a", "b"]).unwrap();
                assert_eq!(popped(first).await, ("k".to_owned(), "a".to_owned()));
                assert_eq!(popped(second).await, ("k".to_owned(), "b".to_owned()));
            })
            .await;
    }

    /// Two pushes of one element before any waiter runs wake two waiters,
    /// not three, so the third keeps its place ahead of the fourth.
    #[tokio::test]
    async fn pushes_wake_only_as_many_waiters_as_elements() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let mut waiters = Vec::new();
                for _ in 0..4 {
                    waiters.push(blocked_pop(&store, &["k"]).await);
                }
                store.rpush("k", &["a"]).unwrap();
                store.rpush("k", &["b"]).unwrap();
                let mut waiters = waiters.into_iter();
                assert_eq!(popped(waiters.next().unwrap()).await.1, "a");
                assert_eq!(popped(waiters.next().unwrap()).await.1, "b");
                store.rpush("k", &["c"]).unwrap();
                assert_eq!(popped(waiters.next().unwrap()).await.1, "c");
                let last = waiters.next().unwrap();
                tokio::task::yield_now().await;
                assert!(!last.is_finished());
                last.abort();
            })
            .await;
    }

    /// A waiter woken by one key takes from that key, not from an earlier
    /// key whose wake-up went to another waiter.
    #[tokio::test]
    async fn a_woken_waiter_takes_from_the_key_that_woke_it() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let both = blocked_pop(&store, &["k1", "k2"]).await;
                let first = blocked_pop(&store, &["k1"]).await;
                store.rpush("k2", &["b"]).unwrap();
                store.rpush("k1", &["a"]).unwrap();
                assert_eq!(popped(both).await, ("k2".to_owned(), "b".to_owned()));
                assert_eq!(popped(first).await, ("k1".to_owned(), "a".to_owned()));
            })
            .await;
    }

    /// A waiter woken for an element that is gone by the time it runs keeps
    /// its place: here the element `B` was woken for is taken by `A`, whose
    /// own key was emptied by a non-blocking pop.
    #[tokio::test]
    async fn a_waiter_woken_for_nothing_keeps_its_place() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let a = blocked_pop(&store, &["x", "y"]).await;
                let b = blocked_pop(&store, &["y"]).await;
                let c = blocked_pop(&store, &["y"]).await;
                store.rpush("x", &["1"]).unwrap();
                store.rpush("y", &["2"]).unwrap();
                assert_eq!(store.lpop("x", 1).unwrap(), ["1"]);
                assert_eq!(popped(a).await, ("y".to_owned(), "2".to_owned()));
                tokio::task::yield_now().await;
                store.rpush("y", &["3"]).unwrap();
                assert_eq!(popped(b).await, ("y".to_owned(), "3".to_owned()));
                tokio::task::yield_now().await;
                assert!(!c.is_finished());
                c.abort();
            })
            .await;
    }

    /// Waiters woken for elements that are gone go back in the order they
    /// first waited, not the order they ran in.
    #[tokio::test]
    async fn waiters_woken_for_nothing_go_back_in_order() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let first = blocked_pop(&store, &["k"]).await;
                let second = blocked_pop(&store, &["k"]).await;
                let third = blocked_pop(&store, &["k"]).await;
                store.rpush("k", &["a", "b"]).unwrap();
                assert_eq!(store.lpop("k", 2).unwrap(), ["a", "b"]);
                tokio::task::yield_now().await;
                store.rpush("k", &["c"]).unwrap();
                assert_eq!(popped(first).await, ("k".to_owned(), "c".to_owned()));
                tokio::task::yield_now().await;
                assert!(!second.is_finished());
                assert!(!third.is_finished());
                second.abort();
                third.abort();
            })
            .await;
    }

    /// A snapshot loaded while a push's wake-up is outstanding wakes one
    /// waiter too many; that waiter keeps its place.
    #[tokio::test]
    async fn a_snapshot_after_a_push_keeps_waiters_in_order() {
        let leader = Store::default();
        leader.rpush("k", &["s"]).unwrap();
        let rdb = leader.snapshot().into_rdb(&AtomicBool::new(false)).unwrap();
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let a = blocked_pop(&store, &["k"]).await;
                let b = blocked_pop(&store, &["k"]).await;
                let c = blocked_pop(&store, &["k"]).await;
                store.rpush("k", &["p"]).unwrap();
                store.load_rdb(&rdb).unwrap();
                assert_eq!(popped(a).await, ("k".to_owned(), "s".to_owned()));
                tokio::task::yield_now().await;
                store.rpush("k", &["t"]).unwrap();
                assert_eq!(popped(b).await, ("k".to_owned(), "t".to_owned()));
                tokio::task::yield_now().await;
                assert!(!c.is_finished());
                c.abort();
            })
            .await;
    }

    /// A waiter dropped after a wake-up it never ran for passes it on.
    #[tokio::test]
    async fn a_dropped_waiter_passes_its_wake_up_on() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let first = blocked_pop(&store, &["k"]).await;
                let second = blocked_pop(&store, &["k"]).await;
                store.rpush("k", &["a"]).unwrap();
                first.abort();
                assert_eq!(popped(second).await, ("k".to_owned(), "a".to_owned()));
            })
            .await;
    }

    /// A waiter whose waking key no longer holds a list scans its keys in
    /// order instead of failing on that key.
    #[tokio::test]
    async fn a_waking_key_of_another_type_falls_back_to_the_scan() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let waiter = blocked_pop(&store, &["x", "y"]).await;
                store.rpush("y", &["1"]).unwrap();
                store.set("y", Arc::from(&b"v"[..]), None);
                store.rpush("x", &["2"]).unwrap();
                assert_eq!(popped(waiter).await, ("x".to_owned(), "2".to_owned()));
            })
            .await;
    }

    /// A dropped waiter does not pass its wake-up on to a key that no
    /// longer holds a list.
    #[tokio::test]
    async fn a_dropped_waiter_keeps_a_wake_up_for_a_replaced_key() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let first = blocked_pop(&store, &["k"]).await;
                let second = blocked_pop(&store, &["k"]).await;
                store.rpush("k", &["a"]).unwrap();
                store.set("k", Arc::from(&b"v"[..]), None);
                first.abort();
                tokio::task::yield_now().await;
                tokio::task::yield_now().await;
                assert!(!second.is_finished());
                second.abort();
            })
            .await;
    }

    /// A waiter woken but run only after its deadline times out, and the
    /// next waiter gets the element.
    #[tokio::test]
    async fn a_waiter_run_after_its_deadline_passes_its_wake_up_on() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let waiting = Rc::new(Cell::new(false));
                let timed = tokio::task::spawn_local({
                    let (store, waiting) = (Rc::clone(&store), Rc::clone(&waiting));
                    async move {
                        store
                            .blpop(&["k"], 0.05, || {
                                waiting.set(true);
                                Ok(())
                            })
                            .await
                            .unwrap()
                    }
                });
                while !waiting.get() {
                    tokio::task::yield_now().await;
                }
                let other = blocked_pop(&store, &["k"]).await;
                store.rpush("k", &["a"]).unwrap();
                // Block the thread past the deadline before the waiter runs.
                std::thread::sleep(std::time::Duration::from_millis(60));
                assert_eq!(timed.await.unwrap(), None);
                assert_eq!(popped(other).await, ("k".to_owned(), "a".to_owned()));
            })
            .await;
    }

    /// A wait that times out does not leave its registration behind.
    #[tokio::test]
    async fn timed_out_waits_do_not_pile_up() {
        let store = Store::default();
        for _ in 0..3 {
            assert_eq!(store.blpop(&["k"], 0.001, || Ok(())).await.unwrap(), None);
        }
        assert!(store.list_waiters.borrow().is_empty());
    }

    #[test]
    fn emptying_a_list_or_sorted_set_deletes_the_key() {
        let store = Store::default();
        store.rpush("l", &["a", "b"]).unwrap();
        assert_eq!(store.lpop("l", 1).unwrap(), ["a"]);
        assert_eq!(store.type_("l"), "list");
        let watched = Rc::new(Cell::new(false));
        store.add_watcher("l", Rc::clone(&watched));
        assert_eq!(store.lpop("l", 5).unwrap(), ["b"]);
        assert_eq!(store.type_("l"), "none");
        assert!(watched.get());

        store.rpush("b", &["v"]).unwrap();
        let popped = futures::executor::block_on(store.blpop(&["b"], 0.0, || Ok(()))).unwrap();
        assert_eq!(popped, Some(("b".to_owned(), "v".to_owned())));
        assert_eq!(store.type_("b"), "none");

        // Deleting an already-empty list notifies watchers, too.
        store.rpush("e", &[]).unwrap();
        let empty = Rc::new(Cell::new(false));
        store.add_watcher("e", Rc::clone(&empty));
        assert_eq!(store.lpop("e", 0).unwrap(), Vec::<String>::new());
        assert_eq!(store.type_("e"), "none");
        assert!(empty.get());

        store.zadd("z", &[(1.0, "m")]).unwrap();
        assert_eq!(store.zrem("z", &["other"]).unwrap(), 0);
        assert_eq!(store.type_("z"), "zset");
        assert_eq!(store.zrem("z", &["m"]).unwrap(), 1);
        assert_eq!(store.type_("z"), "none");
        assert_eq!(store.db_size(), 0);
    }

    /// A stream named twice answers once per start, in argument order, as
    /// in Redis, whether the read finds entries at once or after a wait.
    #[tokio::test]
    async fn xread_answers_each_stream_argument() {
        let store = Rc::new(Store::default());
        let add = |key, id| {
            store
                .add_stream_entry(key, id, vec![("f".into(), "v".into())])
                .unwrap();
        };
        add("s", "1-1");
        add("s", "2-1");
        add("t", "1-1");
        let read = store
            .get_bulk_stream_entries(
                &[("s", "0-0"), ("t", "0"), ("s", "1-1")],
                XReadBlockType::NoWait,
                || Ok(()),
            )
            .await
            .unwrap();
        let ids = all_entry_ids(&read);
        assert_eq!(
            ids,
            [
                ("s", vec!["1-1".to_owned(), "2-1".to_owned()]),
                ("t", vec!["1-1".to_owned()]),
                ("s", vec!["2-1".to_owned()]),
            ]
        );

        // Blocked on `e` (missing) and `d` from `$`. Both keys get an entry
        // before the reader runs; the reply follows the arguments, not the
        // order the keys were written, and `d $` starts at the `1-0` the
        // call saw.
        add("d", "1-0");
        tokio::task::LocalSet::new()
            .run_until(async {
                let reader = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        let read = store
                            .get_bulk_stream_entries(
                                &[("e", "0-0"), ("d", "$"), ("e", "1-0"), ("d", "$")],
                                XReadBlockType::WaitIndefinitely,
                                || Ok(()),
                            )
                            .await
                            .unwrap();
                        all_entry_ids(&read)
                    }
                });
                tokio::task::yield_now().await;
                add("d", "2-0");
                add("e", "2-0");
                let two = || vec!["2-0".to_owned()];
                assert_eq!(
                    reader.await.unwrap(),
                    [("e", two()), ("d", two()), ("e", two()), ("d", two())]
                );
            })
            .await;
    }

    /// Each reply entry of `XREAD` as its key and entry IDs, in order.
    fn all_entry_ids<'k>(read: &[(&'k str, StreamValue)]) -> Vec<(&'k str, Vec<String>)> {
        read.iter()
            .map(|(key, entries)| (*key, entries.iter().map(|(id, _)| id.to_string()).collect()))
            .collect()
    }

    /// The entry IDs `XREAD` returned for the first occurrence of `key`.
    fn entry_ids(read: &[(&str, StreamValue)], key: &str) -> Vec<String> {
        let (_, entries) = read.iter().find(|(k, _)| *k == key).expect("key in reply");
        entries.iter().map(|(id, _)| id.to_string()).collect()
    }

    /// Block an `XREAD` on `key` from `start`, then run `write`; return the
    /// IDs it read, or `None` if it is still blocked.
    async fn read_after(
        store: &Rc<Store>,
        key: &'static str,
        start: &'static str,
        write: impl FnOnce(),
    ) -> Option<Vec<String>> {
        let reader = tokio::task::spawn_local({
            let store = Rc::clone(store);
            async move {
                store
                    .get_bulk_stream_entries(
                        &[(key, start)],
                        XReadBlockType::WaitIndefinitely,
                        || Ok(()),
                    )
                    .await
                    .unwrap()
            }
        });
        tokio::task::yield_now().await;
        write();
        tokio::task::yield_now().await;
        if !reader.is_finished() {
            reader.abort();
            return None;
        }
        let read = reader.await.unwrap();
        Some(entry_ids(&read, key))
    }

    #[tokio::test]
    async fn loading_a_snapshot_serves_blocked_readers() {
        let leader = Store::default();
        for id in ["1-1", "2-1"] {
            leader
                .add_stream_entry("s", id, vec![("f".into(), "v".into())])
                .unwrap();
        }
        leader
            .add_stream_entry("t", "1-1", vec![("f".into(), "v".into())])
            .unwrap();
        leader.rpush("l", &["a"]).unwrap();
        let rdb = leader.snapshot().into_rdb(&AtomicBool::new(false)).unwrap();

        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let popped = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move { store.blpop(&["l"], 0.0, || Ok(())).await.unwrap() }
                });
                tokio::task::yield_now().await;
                // A reader of two loaded streams gets both, with every
                // entry after its start, not just the last.
                let read = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[("s", "0"), ("t", "0")],
                                XReadBlockType::WaitIndefinitely,
                                || Ok(()),
                            )
                            .await
                            .unwrap()
                    }
                });
                tokio::task::yield_now().await;
                store.load_rdb(&rdb).unwrap();
                let read = read.await.unwrap();
                let ids = |key| entry_ids(&read, key);
                assert_eq!(ids("s"), ["1-1", "2-1"]);
                assert_eq!(ids("t"), ["1-1"]);
                let popped = tokio::time::timeout(Duration::from_secs(1), popped)
                    .await
                    .expect("BLPOP still blocked")
                    .unwrap();
                assert_eq!(popped, Some(("l".to_owned(), "a".to_owned())));
            })
            .await;
    }

    /// A reader woken by a snapshot that finds its stream gone by the time
    /// it runs waits again, and a later `XADD` still wakes it.
    #[tokio::test]
    async fn a_reader_woken_by_a_snapshot_stays_registered() {
        let leader = Store::default();
        leader
            .add_stream_entry("s", "1-1", vec![("f".into(), "v".into())])
            .unwrap();
        let rdb = leader.snapshot().into_rdb(&AtomicBool::new(false)).unwrap();

        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let read = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[("s", "0")],
                                XReadBlockType::WaitIndefinitely,
                                || Ok(()),
                            )
                            .await
                            .unwrap()
                    }
                });
                tokio::task::yield_now().await;
                store.load_rdb(&rdb).unwrap();
                store.del(&["s"]);
                tokio::task::yield_now().await;
                assert!(!read.is_finished());
                store
                    .add_stream_entry("s", "2-1", vec![("f".into(), "v".into())])
                    .unwrap();
                let read = tokio::time::timeout(Duration::from_secs(1), read)
                    .await
                    .expect("XREAD still blocked")
                    .unwrap();
                assert_eq!(entry_ids(&read, "s"), ["2-1"]);
            })
            .await;
    }

    #[tokio::test]
    async fn blocked_xread_wakes_once_its_stream_is_created() {
        let store = Rc::new(Store::default());
        let fields = || vec![("f".to_owned(), "v".to_owned())];
        let add = |key, id| {
            store.add_stream_entry(key, id, fields()).unwrap();
        };
        tokio::task::LocalSet::new()
            .run_until(async {
                // A stream that does not exist yet.
                let read = read_after(&store, "new", "$", || add("new", "1-1")).await;
                assert_eq!(read, Some(vec!["1-1".to_owned()]));

                // A stream deleted, then created again.
                add("del", "1-1");
                let read = read_after(&store, "del", "$", || {
                    store.del(&["del"]);
                    add("del", "2-1");
                })
                .await;
                assert_eq!(read, Some(vec!["2-1".to_owned()]));

                // A stream that expired, then created again.
                add("exp", "1-1");
                let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
                store.entries.borrow_mut().get_mut("exp").unwrap().expiry =
                    Entry::new(Value::List(Arc::default()), past).expiry;
                let read = read_after(&store, "exp", "0", || add("exp", "1-1")).await;
                assert_eq!(read, Some(vec!["1-1".to_owned()]));

                // An entry appended to an expired stream, as a replica does
                // before the leader's `DEL`, wakes no one. Its recreation does.
                add("hidden", "1-1");
                store.entries.borrow_mut().get_mut("hidden").unwrap().expiry =
                    Entry::new(Value::List(Arc::default()), past).expiry;
                store.set_expiry_mode(ExpiryMode::Hide);
                let reader = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[("hidden", "0")],
                                XReadBlockType::WaitIndefinitely,
                                || Ok(()),
                            )
                            .await
                            .unwrap()
                    }
                });
                tokio::task::yield_now().await;
                // A replica applies the leader's write, then serves clients.
                store.set_expiry_mode(ExpiryMode::Ignore);
                add("hidden", "2-1");
                store.set_expiry_mode(ExpiryMode::Hide);
                tokio::task::yield_now().await;
                assert!(!reader.is_finished());
                store.del(&["hidden"]);
                add("hidden", "3-1");
                let read = reader.await.unwrap();
                let ids = entry_ids(&read, "hidden");
                assert_eq!(ids, ["3-1"]);
                store.set_expiry_mode(ExpiryMode::Drop);

                // Only an entry after the start ID wakes the reader.
                let read = read_after(&store, "strict", "5-0", || add("strict", "5-0")).await;
                assert_eq!(read, None);
                tokio::task::yield_now().await;

                // A key named twice wakes on an entry after either start.
                let reader = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[("dup", "0-0"), ("dup", "100-0")],
                                XReadBlockType::WaitIndefinitely,
                                || Ok(()),
                            )
                            .await
                            .unwrap()
                    }
                });
                tokio::task::yield_now().await;
                add("dup", "1-0");
                tokio::task::yield_now().await;
                assert!(reader.is_finished());
                let read = reader.await.unwrap();
                // Only the first start has an entry after it.
                assert_eq!(read.len(), 1);
                assert_eq!(entry_ids(&read, "dup"), ["1-0"]);

                // Every read removed its waiters, woken or not.
                assert!(store.stream_waiters.borrow().is_empty());
            })
            .await;
    }

    #[tokio::test]
    async fn woken_xread_reads_the_store_again() {
        let store = Rc::new(Store::default());
        let fields = || vec![("f".to_owned(), "v".to_owned())];
        let add = |key, id| {
            store.add_stream_entry(key, id, fields()).unwrap();
        };
        tokio::task::LocalSet::new()
            .run_until(async {
                // A replica's reader is woken by the leader's append to a
                // live stream, which expires before the reader runs. A new
                // read would find no stream, so the reader keeps waiting.
                add("s", "1-1");
                let soon = Some(SystemTime::now() + std::time::Duration::from_secs(60));
                store.entries.borrow_mut().get_mut("s").unwrap().expiry =
                    Entry::new(Value::List(Arc::default()), soon).expiry;
                store.set_expiry_mode(ExpiryMode::Hide);
                let reader = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[("s", "$")],
                                XReadBlockType::WaitIndefinitely,
                                || Ok(()),
                            )
                            .await
                            .unwrap()
                    }
                });
                tokio::task::yield_now().await;
                store.set_expiry_mode(ExpiryMode::Ignore);
                add("s", "2-1");
                store.set_expiry_mode(ExpiryMode::Hide);
                let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
                store.entries.borrow_mut().get_mut("s").unwrap().expiry =
                    Entry::new(Value::List(Arc::default()), past).expiry;
                tokio::task::yield_now().await;
                assert!(!reader.is_finished());
                assert_eq!(store.db_size(), 1);

                // It still waits after its start, which `$` fixed at 1-1.
                store.del(&["s"]);
                add("s", "1-2");
                let read = reader.await.unwrap();
                assert_eq!(entry_ids(&read, "s"), ["1-2"]);
                store.set_expiry_mode(ExpiryMode::Drop);

                // It returns every entry after its start, not only the one
                // that woke it, as Redis does.
                add("many", "1-1");
                let read = read_after(&store, "many", "$", || {
                    add("many", "2-1");
                    add("many", "3-1");
                })
                .await;
                assert_eq!(read, Some(vec!["2-1".to_owned(), "3-1".to_owned()]));

                // A key that holds another type when the reader runs does
                // not serve it.
                let read = read_after(&store, "typed", "$", || {
                    add("typed", "1-1");
                    store.del(&["typed"]);
                    store.set("typed", Arc::from(&b"v"[..]), None);
                })
                .await;
                assert_eq!(read, None);

                // A read woken for nothing still ends at its timeout.
                let reader = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[("gone", "$")],
                                XReadBlockType::Wait(Duration::from_millis(50)),
                                || Ok(()),
                            )
                            .await
                            .unwrap()
                    }
                });
                tokio::task::yield_now().await;
                add("gone", "1-1");
                store.del(&["gone"]);
                assert!(reader.await.unwrap().is_empty());

                tokio::task::yield_now().await;
                assert!(store.stream_waiters.borrow().is_empty());
            })
            .await;
    }

    #[test]
    fn hide_mode_writes_leave_an_expired_key() {
        let store = Store::default();
        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        store.zadd("z", &[(1.0, "m")]).unwrap();
        store.entries.borrow_mut().get_mut("z").unwrap().expiry =
            Entry::new(Value::List(Arc::default()), past).expiry;

        store.set_expiry_mode(ExpiryMode::Hide);
        assert_eq!(store.zrem("z", &["m"]).unwrap(), 0);
        store.set_expiry_mode(ExpiryMode::Ignore);
        assert_eq!(store.zcard("z").unwrap(), 1);
    }

    #[test]
    fn expiry_modes_follow_redis() {
        let store = Store::default();
        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        let read = |store: &Store| store.with_string("k", |v| v.is_some()).unwrap();

        // A replica hides an expired key from clients but keeps it.
        store.set("k", Arc::from(&b"10"[..]), past);
        store.set_expiry_mode(ExpiryMode::Hide);
        assert!(!read(&store));
        assert_eq!(store.db_size(), 1);
        assert_eq!(store.keys("*").unwrap(), Vec::<String>::new());
        assert_eq!(store.type_("k"), "none");
        assert_eq!(store.db_size(), 1);

        // The leader's next write finds it, as the leader did.
        store.set_expiry_mode(ExpiryMode::Ignore);
        assert_eq!(store.incr("k").unwrap(), 11);

        // A leader drops it and records the drop.
        store.set_expiry_mode(ExpiryMode::Drop);
        assert!(!read(&store));
        assert_eq!(store.db_size(), 0);
        assert_eq!(store.take_expired(), ["k"]);
    }

    #[test]
    fn reads_treat_an_expired_key_as_missing() {
        let store = Store::default();
        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        store.entries.borrow_mut().insert(
            Key::from("l"),
            Entry::new(
                Value::List(Arc::new(ListRecord::from(["a".to_owned()]))),
                past,
            ),
        );

        store.set_expiry_mode(ExpiryMode::Hide);
        assert_eq!(store.lrange("l", 0, -1).unwrap(), Vec::<String>::new());
        assert_eq!(store.llen("l").unwrap(), 0);
        assert_eq!(store.db_size(), 1);

        store.set_expiry_mode(ExpiryMode::Drop);
        assert_eq!(store.llen("l").unwrap(), 0);
        assert_eq!(store.db_size(), 0);
        assert_eq!(store.take_expired(), ["l"]);
    }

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

    #[test]
    fn lrange_clamps_and_handles_empty_ranges() {
        let store = Store::default();
        store.rpush("l", &["a", "b", "c"]).unwrap();
        let range = |start, end| store.lrange("l", start, end).unwrap();
        let none: [&str; 0] = [];
        assert_eq!(range(0, -1), ["a", "b", "c"]);
        assert_eq!(range(-2, -1), ["b", "c"]);
        assert_eq!(range(-100, 100), ["a", "b", "c"]);
        assert_eq!(range(1, 1), ["b"]);
        assert_eq!(range(2, 1), none);
        assert_eq!(range(3, 10), none);
        assert_eq!(range(-1, -2), none);
        assert_eq!(range(0, -4), none);
        assert_eq!(store.lrange("missing", 0, -1).unwrap(), none);

        store.lpop("l", 3).unwrap();
        assert_eq!(range(0, -1), none);
        assert_eq!(range(0, 0), none);
    }

    fn big_list() -> Value {
        Value::List(Arc::new(
            (0..=LAZYFREE_THRESHOLD).map(|i| i.to_string()).collect(),
        ))
    }

    fn insert(store: &Store, key: &str, value: Value, expiry: Option<NonZeroU64>) {
        store
            .entries
            .borrow_mut()
            .insert(Key::from(key), Entry { value, expiry });
    }

    #[test]
    fn overwriting_or_deleting_a_large_value_frees_it_in_the_background() {
        let store = Store::default();
        insert(&store, "k", big_list(), None);
        store.set("k", Arc::from(&b"v"[..]), None);
        assert!(store.lazy_free.is_started());

        let store = Store::default();
        insert(&store, "k", big_list(), None);
        assert_eq!(store.del(&["k"]), 1);
        assert!(store.lazy_free.is_started());
    }

    #[test]
    fn small_values_are_freed_inline() {
        let store = Store::default();
        let small = Value::List(Arc::new(
            (0..LAZYFREE_THRESHOLD).map(|i| i.to_string()).collect(),
        ));
        insert(&store, "k", small, None);
        store.set("k", Arc::from(&b"v"[..]), None);
        store.set("k", Arc::from(&b"w"[..]), None);
        assert_eq!(store.del(&["k"]), 1);
        assert!(!store.lazy_free.is_started());
    }

    #[test]
    fn expired_large_values_are_freed_in_the_background() {
        let expired = Some(NonZeroU64::MIN);
        // Each way an expired key leaves the keyspace on access.
        let paths: [fn(&Store); 4] = [
            |store| assert!(store.with_string("k", |rec| rec.is_none()).unwrap()),
            |store| assert_eq!(store.keys("*").unwrap(), Vec::<String>::new()),
            |store| assert_eq!(store.lpop("k", 1).unwrap(), Vec::<String>::new()),
            |store| {
                store
                    .add_stream_entry("k", "*", vec![("f".into(), "v".into())])
                    .unwrap();
            },
        ];
        for path in paths {
            let store = Store::default();
            insert(&store, "k", big_list(), expired);
            path(&store);
            assert!(store.lazy_free.is_started());
            assert_eq!(store.take_expired(), ["k"]);
        }
    }

    #[test]
    fn a_replica_keeps_expired_values_until_the_leader_deletes_them() {
        let store = Store::default();
        store.set_expiry_mode(ExpiryMode::Hide);
        insert(&store, "k", big_list(), Some(NonZeroU64::MIN));
        assert_eq!(store.lpop("k", 1).unwrap(), Vec::<String>::new());
        assert_eq!(store.db_size(), 1);
        assert!(!store.lazy_free.is_started());
    }

    #[test]
    fn flushall_async_hands_off_a_large_keyspace() {
        let store = Store::default();
        for i in 0..=LAZYFREE_THRESHOLD {
            store.set(&i.to_string(), Arc::from(&b"v"[..]), None);
        }
        let flag = Rc::new(Cell::new(false));
        store.add_watcher("0", flag.clone());
        store.flushall_async();
        assert_eq!(store.db_size(), 0);
        assert!(flag.get());
        assert!(store.lazy_free.is_started());
    }

    #[test]
    fn flushall_async_frees_a_small_keyspace_inline() {
        let store = Store::default();
        store.set("k", Arc::from(&b"v"[..]), None);
        store.flushall_async();
        assert_eq!(store.db_size(), 0);
        assert!(!store.lazy_free.is_started());
    }

    #[test]
    fn flushall_sync_frees_inline() {
        let store = Store::default();
        insert(&store, "k", big_list(), None);
        store.flushall();
        assert_eq!(store.db_size(), 0);
        assert!(!store.lazy_free.is_started());
    }

    /// Every value as a comparable string, by key.
    fn dump(entries: &HashMap<String, Entry>) -> Vec<(String, String)> {
        let mut out: Vec<_> = entries
            .iter()
            .map(|(key, entry)| {
                let value = match &entry.value {
                    Value::String(s) => String::from_utf8_lossy(s).into_owned(),
                    Value::List(list) => format!("{list:?}"),
                    Value::SortedSet(set) => format!("{:?}", set.range(0, -1)),
                    Value::Stream(stream) => format!(
                        "{:?}",
                        stream
                            .entries()
                            .map(|(id, fields)| (id.parts(), fields.clone()))
                            .collect::<Vec<_>>()
                    ),
                };
                (key.clone(), value)
            })
            .collect();
        out.sort();
        out
    }

    #[test]
    fn a_snapshot_keeps_the_data_from_when_it_was_taken() {
        let store = Store::default();
        store.set("s", Arc::from(&b"1"[..]), None);
        store.rpush("l", &["a", "b"]).unwrap();
        store.zadd("z", &[(1.0, "m"), (2.0, "n")]).unwrap();
        store
            .add_stream_entry("x", "1-1", vec![("f".into(), "v".into())])
            .unwrap();
        store.set("gone", Arc::from(&b"v"[..]), None);
        let before = dump(
            &rdb::load(&store.snapshot().into_rdb(&AtomicBool::new(false)).unwrap()[..]).unwrap(),
        );

        let snapshot = store.snapshot();
        store.incr("s").unwrap();
        store.rpush("l", &["c"]).unwrap();
        store.lpop("l", 1).unwrap();
        store.zadd("z", &[(3.0, "m")]).unwrap();
        store.zrem("z", &["n"]).unwrap();
        store
            .add_stream_entry("x", "2-1", vec![("f".into(), "w".into())])
            .unwrap();
        store.del(&["gone"]);
        store.set("new", Arc::from(&b"v"[..]), None);
        let taken =
            dump(&rdb::load(&snapshot.into_rdb(&AtomicBool::new(false)).unwrap()[..]).unwrap());
        assert_eq!(taken, before);

        // The store itself has every write.
        assert_eq!(store.lrange("l", 0, -1).unwrap(), ["b", "c"]);
        assert_eq!(store.zrange("z", 0, -1).unwrap(), ["m"]);
        assert!(store.with_string("s", |v| **v.unwrap() == *b"2").unwrap());
        assert_eq!(store.db_size(), 5);
    }

    #[test]
    fn a_snapshot_shares_values_instead_of_copying_them() {
        let store = Store::default();
        insert(&store, "l", big_list(), None);
        let snapshot = store.snapshot();
        let entries = store.entries.borrow();
        let (Value::List(stored), Value::List(taken)) =
            (&entries["l"].value, &snapshot.0[0].1.value)
        else {
            panic!("l is not a list")
        };
        assert!(Arc::ptr_eq(stored, taken));
    }

    #[test]
    fn a_write_to_a_shared_list_copies_only_the_ends_it_touches() {
        let store = Store::default();
        let items: Vec<String> = (0..10_000).map(|i| i.to_string()).collect();
        let refs: Vec<&str> = items.iter().map(String::as_str).collect();
        store.rpush("l", &refs).unwrap();
        let snapshot = store.snapshot();
        store.rpush("l", &["back"]).unwrap();
        store.lpush("l", &["front"]).unwrap();
        assert_eq!(store.lpop("l", 2).unwrap(), ["front", "0"]);
        let entries = store.entries.borrow();
        let (Value::List(stored), Value::List(taken)) =
            (&entries["l"].value, &snapshot.0[0].1.value)
        else {
            panic!("l is not a list")
        };
        // At most the first and last chunks differ from the snapshot's.
        assert!(stored.chunks_not_shared_with(taken) <= 2);
        assert!(taken.chunks_not_shared_with(stored) <= 2);
        assert_eq!(taken.len(), 10_000);
        assert!(taken.iter().eq(items.iter()));
    }

    #[test]
    fn a_write_to_a_shared_set_leaves_the_snapshot_as_it_was() {
        let store = Store::default();
        let members: Vec<String> = (0..10_000).map(|i| format!("m{i}")).collect();
        let scored: Vec<(f64, &str)> = (0..)
            .map(f64::from)
            .zip(members.iter().map(String::as_str))
            .collect();
        store.zadd("z", &scored).unwrap();
        let snapshot = store.snapshot();
        store.zadd("z", &[(-1.0, "m5000"), (0.5, "new")]).unwrap();
        store.zrem("z", &["m0"]).unwrap();
        assert_eq!(store.zrange("z", 0, 2).unwrap(), ["m5000", "new", "m1"]);
        let entries = store.entries.borrow();
        let Value::SortedSet(taken) = &snapshot.0[0].1.value else {
            panic!("z is not a sorted set")
        };
        assert_eq!(taken.len(), 10_000);
        assert_eq!(taken.rank("m5000"), Some(5000));
        assert_eq!(taken.score("new"), None);
        assert!(taken
            .entries()
            .map(|(m, _)| m)
            .eq(members.iter().map(String::as_str)));
        assert!(matches!(&entries["z"].value, Value::SortedSet(s) if s.len() == 10_000));
    }

    #[test]
    fn removing_nothing_does_not_copy_a_shared_set() {
        let store = Store::default();
        store.zadd("z", &[(1.0, "m")]).unwrap();
        let snapshot = store.snapshot();
        assert_eq!(store.zrem("z", &["absent"]).unwrap(), 0);
        let entries = store.entries.borrow();
        let (Value::SortedSet(stored), Value::SortedSet(taken)) =
            (&entries["z"].value, &snapshot.0[0].1.value)
        else {
            panic!("z is not a sorted set")
        };
        assert!(Arc::ptr_eq(stored, taken));
    }

    #[test]
    fn a_cancelled_snapshot_stops() {
        let store = Store::default();
        store.set("k", Arc::from(&b"v"[..]), None);
        assert!(store.snapshot().into_rdb(&AtomicBool::new(true)).is_err());
    }

    #[test]
    fn a_snapshot_can_move_to_another_thread() {
        fn assert_send<T: Send + 'static>() {}
        assert_send::<Snapshot>();
    }

    /// Prints how long a full resync holds the command thread, against how
    /// long encoding takes elsewhere. Run it with
    /// `cargo test --release --lib -- --ignored --nocapture snapshot_stall`.
    #[test]
    #[ignore = "a measurement, not a check"]
    fn snapshot_stall() {
        let store = Store::default();
        let value: Arc<[u8]> = Arc::from(&b"a value of moderate size"[..]);
        for i in 0..1_000_000 {
            store.set(&format!("key:{i}"), Arc::clone(&value), None);
        }
        let items: Vec<String> = (0..1_000_000).map(|i| format!("item{i}")).collect();
        let refs: Vec<&str> = items.iter().map(String::as_str).collect();
        store.rpush("list", &refs).unwrap();
        let members: Vec<(f64, &str)> = (0..).map(f64::from).zip(refs.iter().copied()).collect();
        store.zadd("zset", &members).unwrap();
        for i in 1..=1_000_000 {
            let fields = vec![("field".to_owned(), "value".to_owned())];
            store
                .add_stream_entry("stream", &format!("{i}-1"), fields)
                .unwrap();
        }

        let start = Instant::now();
        let snapshot = store.snapshot();
        eprintln!("snapshot, on the command thread: {:?}", start.elapsed());
        let start = Instant::now();
        store.rpush("list", &["x"]).unwrap();
        eprintln!("first write to a shared list: {:?}", start.elapsed());
        let start = Instant::now();
        store.zadd("zset", &[(0.5, "x")]).unwrap();
        eprintln!("first write to a shared sorted set: {:?}", start.elapsed());
        let start = Instant::now();
        store
            .add_stream_entry("stream", "*", vec![("f".to_owned(), "v".to_owned())])
            .unwrap();
        eprintln!("first write to a shared stream: {:?}", start.elapsed());
        let start = Instant::now();
        let rdb = snapshot.into_rdb(&AtomicBool::new(false)).unwrap();
        eprintln!(
            "encoding, off it: {:?} for {} bytes",
            start.elapsed(),
            rdb.len()
        );
    }

    /// Prints what sorted set commands cost with no snapshot holding the
    /// set. Run it with
    /// `cargo test --release --lib -- --ignored --nocapture zset_cost`.
    #[test]
    #[ignore = "a measurement, not a check"]
    fn zset_cost() {
        const N: u32 = 1_000_000;
        fn time(what: &str, ops: u32, f: impl FnOnce()) {
            let start = Instant::now();
            f();
            eprintln!("{what}: {:?} per call", start.elapsed() / ops);
        }
        // Scores in a fixed pseudo-random order, so inserts land all over
        // the set rather than at one end.
        let mut seed: u32 = 1;
        let mut next = move || {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            f64::from(seed >> 8)
        };
        let members: Vec<String> = (0..N).map(|i| format!("member:{i}")).collect();
        let scores: Vec<f64> = (0..N).map(|_| next()).collect();
        let store = Store::default();
        time("ZADD of a new member", N, || {
            for (member, &score) in members.iter().zip(&scores) {
                store.zadd("z", &[(score, member)]).unwrap();
            }
        });
        time("ZADD that changes a score", N, || {
            for member in &members {
                store.zadd("z", &[(next(), member)]).unwrap();
            }
        });
        time("ZSCORE", N, || {
            for member in &members {
                store.zscore("z", member).unwrap();
            }
        });
        time("ZRANK", N, || {
            for member in &members {
                store.zrank("z", member).unwrap();
            }
        });
        time("ZRANGE of 100 members", N / 10, || {
            for _ in 0..N / 10 {
                store.zrange("z", 0, 99).unwrap();
            }
        });
        time("ZRANGE of 100 members from the middle", N / 10, || {
            for _ in 0..N / 10 {
                store.zrange("z", 500_000, 500_099).unwrap();
            }
        });
        time("ZREM until empty", N, || {
            for member in &members {
                store.zrem("z", &[member]).unwrap();
            }
        });
    }

    /// Prints what list commands cost with no snapshot holding the list.
    /// Run it with
    /// `cargo test --release --lib -- --ignored --nocapture list_cost`.
    #[test]
    #[ignore = "a measurement, not a check"]
    fn list_cost() {
        const N: u32 = 2_000_000;
        fn time(what: &str, ops: u32, f: impl FnOnce()) {
            let start = Instant::now();
            f();
            eprintln!("{what}: {:?} per call", start.elapsed() / ops);
        }
        let store = Store::default();
        time("RPUSH of one element", N, || {
            for _ in 0..N {
                store.rpush("l", &["element"]).unwrap();
            }
        });
        time("LPUSH of one element", N, || {
            for _ in 0..N {
                store.lpush("l", &["element"]).unwrap();
            }
        });
        time("LRANGE of 100 elements", N / 10, || {
            for _ in 0..N / 10 {
                store.lrange("l", 0, 99).unwrap();
            }
        });
        time("LRANGE of 100 elements from the middle", N / 10, || {
            for _ in 0..N / 10 {
                store.lrange("l", 2_000_000, 2_000_099).unwrap();
            }
        });
        time("LPOP until empty", 2 * N, || {
            for _ in 0..2 * N {
                store.lpop("l", 1).unwrap();
            }
        });
        // A list whose length is a multiple of any chunk size up to 1024,
        // so each LPUSH may start a chunk and each LPOP drop it.
        let items: Vec<String> = (0..1024).map(|i| i.to_string()).collect();
        let refs: Vec<&str> = items.iter().map(String::as_str).collect();
        store.rpush("l", &refs).unwrap();
        time("LPUSH then LPOP at a chunk boundary", N, || {
            for _ in 0..N {
                store.lpush("l", &["element"]).unwrap();
                store.lpop("l", 1).unwrap();
            }
        });
    }

    /// Prints what stream commands cost with no snapshot holding the
    /// stream. Run it with
    /// `cargo test --release --lib -- --ignored --nocapture stream_cost`.
    #[test]
    #[ignore = "a measurement, not a check"]
    fn stream_cost() {
        const N: u32 = 1_000_000;
        fn time(what: &str, ops: u32, f: impl FnOnce()) {
            let start = Instant::now();
            f();
            eprintln!("{what}: {:?} per call", start.elapsed() / ops);
        }
        let store = Store::default();
        let ids: Vec<String> = (1..=N).map(|i| format!("{i}-1")).collect();
        time("XADD of one entry", N, || {
            for id in &ids {
                let fields = vec![("field".to_owned(), "value".to_owned())];
                store.add_stream_entry("s", id, fields).unwrap();
            }
        });
        time("XRANGE of 100 entries", N / 10, || {
            for _ in 0..N / 10 {
                store.get_range_stream_entries("s", "-", "100-1").unwrap();
            }
        });
        time("XRANGE of 100 entries from the middle", N / 10, || {
            for _ in 0..N / 10 {
                store
                    .get_range_stream_entries("s", "500000", "500099-1")
                    .unwrap();
            }
        });
        time("XRANGE of the last entry", N, || {
            for _ in 0..N {
                store.get_range_stream_entries("s", "1000000", "+").unwrap();
            }
        });
    }
}
