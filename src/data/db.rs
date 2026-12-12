use std::{
    borrow::ToOwned,
    cell::{Cell, Ref, RefCell},
    collections::{HashMap, HashSet},
    num::NonZeroU64,
    rc::Rc,
    sync::{
        atomic::{AtomicBool, AtomicU32, Ordering},
        Arc,
    },
    time::SystemTime,
};

use ahash::RandomState;
use anyhow::{bail, Result};
use compact_str::CompactString;

use crate::pattern::string_match;
use crate::types::RedisError;

use super::dataset_digest::{self, Sha};
use super::lazy_free::{LazyFree, LAZYFREE_THRESHOLD};
use super::list::{ListRecord, QuicklistStats};
use super::rdb;
use super::shard_map::ShardMap;
use super::sorted_set::SortedSetRecord;
use super::stream::StreamRecord;

mod blocked_lists;
mod blocked_streams;

pub use blocked_lists::{BlockedClient, ListEffect, ListEffects};
use blocked_lists::{InFlight, ListWaiters};
pub use blocked_streams::StreamReady;
use blocked_streams::StreamWaiters;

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

/// What `DEBUG OBJECT` reports of a value (see [`Store::debug_object`]).
pub struct DebugObject {
    /// As `OBJECT ENCODING` names it.
    pub encoding: &'static str,
    /// The bytes of the value in an RDB file, after its type byte.
    pub serialized_len: usize,
    /// The [`Store::lru_clock`] when the key was last looked up.
    pub lru: u32,
    pub idle_seconds: u64,
    /// For a quicklist, its nodes (see [`QuicklistStats`]).
    pub quicklist: Option<QuicklistStats>,
}

pub struct Entry {
    pub(super) value: Value,
    /// Unix milliseconds, the resolution Redis keeps. Half the size of an
    /// `Option<SystemTime>`, which keeps map buckets small.
    pub(super) expiry: Option<NonZeroU64>,
    /// The [`Store::lru_clock`] when the key was last looked up, for
    /// `OBJECT IDLETIME`. Atomic only so the keyspace can go to the lazy
    /// free thread; it is read and written on the command thread alone.
    lru: AtomicU32,
    /// Whether a string is stored as Redis' `raw` encoding whatever its
    /// length, as a string Redis made `raw` stays so when renamed.
    pub(super) raw: bool,
}

impl Clone for Entry {
    fn clone(&self) -> Self {
        Entry {
            value: self.value.clone(),
            expiry: self.expiry,
            lru: AtomicU32::new(self.lru()),
            raw: self.raw,
        }
    }
}

impl Entry {
    pub fn new(value: Value, expiry: Option<SystemTime>) -> Self {
        Entry::with_expiry(value, expiry.map(unix_millis))
    }

    pub(super) fn with_expiry(value: Value, expiry: Option<NonZeroU64>) -> Self {
        Entry {
            value,
            expiry,
            lru: AtomicU32::new(0),
            raw: false,
        }
    }

    pub(super) fn new_stream() -> Self {
        Entry::with_expiry(Value::Stream(Arc::new(StreamRecord::new())), None)
    }

    pub(super) fn new_sorted_set() -> Self {
        Entry::with_expiry(Value::SortedSet(Arc::new(SortedSetRecord::new())), None)
    }

    fn lru(&self) -> u32 {
        self.lru.load(Ordering::Relaxed)
    }

    /// Record a lookup at `clock`, as Redis' `lookupKey` does.
    pub(super) fn touch(&self, clock: u32) {
        self.lru.store(clock, Ordering::Relaxed);
    }

    /// Whether the entry has expired at `now`, in Unix milliseconds.
    pub(super) fn is_expired(&self, now: u64) -> bool {
        self.expiry.is_some_and(|expiry| expiry.get() < now)
    }
}

impl Value {
    /// The name `TYPE` replies with.
    pub(super) fn type_name(&self) -> &'static str {
        match self {
            Value::String(_) => "string",
            Value::Stream(_) => "stream",
            Value::List(_) => "list",
            Value::SortedSet(_) => "zset",
        }
    }
}

impl Entry {
    /// Whether this entry, at `key`, is a string Redis holds as `raw`: one
    /// that keeps that encoding under any other name.
    fn is_raw_string(&self, key: &str) -> bool {
        self.string_encoding(key) == "raw"
    }
}

/// A number picked at random below `n`, or `None` if `n` is 0. Each
/// `std` hasher state has new random keys, so the hash of a constant is
/// as good as random.
fn random_below(n: usize) -> Option<usize> {
    use std::hash::BuildHasher;
    let n = u64::try_from(n).ok().filter(|&n| n > 0)?;
    let random = std::hash::RandomState::new().hash_one(0u8);
    usize::try_from(random % n).ok()
}

/// `time` in Unix milliseconds. Times before 1970 become 1 ms, which has
/// already passed.
pub(super) fn unix_millis(time: SystemTime) -> NonZeroU64 {
    let millis = time
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    NonZeroU64::new(millis).unwrap_or(NonZeroU64::MIN)
}

/// Store key. Keys up to 24 bytes live inline in the map bucket, so a lookup
/// compares them without chasing a pointer to a separate heap allocation.
pub(super) type Key = CompactString;

/// The keys and their entries. Sharded, so `SCAN` can walk it in an order
/// that its growing and shrinking leave unchanged (see [`ShardMap::scan`]).
pub(super) type Keyspace = ShardMap<Key, Entry>;

type Map<K, V> = HashMap<K, V, RandomState>;

/// The keyspace at one moment (see [`Databases::snapshot`]). It shares its
/// values with the store, and is `Send`, so it can be encoded on another
/// thread while the command thread goes on serving clients, as Redis'
/// forked child writes its snapshot. Values freed by dropping it are freed
/// on the thread that drops it.
pub struct Snapshot {
    /// The keys of each database, by index.
    pub(super) dbs: Vec<(usize, Vec<(Key, Entry)>)>,
    /// The database the replication stream is in at the snapshot, if it is
    /// for a replica.
    pub(super) stream_db: Option<usize>,
}

impl Snapshot {
    /// This snapshot, for a replica that is to apply the stream after it
    /// starting in database `db`.
    #[must_use]
    pub fn in_stream_db(self, db: usize) -> Self {
        Self {
            stream_db: Some(db),
            ..self
        }
    }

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
        let dbs = self.dbs.into_iter().map(|(db, entries)| {
            let entries = entries
                .into_iter()
                .take_while(|_| !cancelled.load(Ordering::Relaxed));
            (db, entries)
        });
        rdb::save_dbs(&mut rdb, dbs, self.stream_db)?;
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
    /// propagates a `DEL` for it (see [`Store::take_list_effects`]).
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

/// One client's `WATCH` of a key, as Redis' `watchedKey`.
struct Watch {
    /// The client's flag, set once a key it watches changes.
    dirty: Rc<Cell<bool>>,
    /// Whether the key had already expired, but was still held, when
    /// watched, as on a replica or a paused leader. Dropping it then is no
    /// change; once it is gone, the flag clears.
    expired: Cell<bool>,
}

impl Watch {
    /// Mark the client dirty, unless the key was watched expired and is
    /// now `gone`, which only clears that flag, as Redis'
    /// `touchWatchedKey` does.
    fn touch(&self, gone: bool) {
        if self.expired.get() && gone {
            self.expired.set(false);
        } else {
            self.dirty.set(true);
        }
    }
}

/// The keyspace. It is owned by one thread, so the maps need no locks; a
/// borrow must never be held across an `.await`.
#[derive(Default)]
pub struct Store {
    pub(super) entries: RefCell<Keyspace>,
    /// Blocked `BLPOP`s by the keys they wait on, each queue ordered by the
    /// ID of the `BLPOP`, oldest first.
    list_waiters: RefCell<Map<String, ListWaiters>>,
    /// Keys pushed to while a `BLPOP` waits on them, in the order they
    /// became ready, not yet served (see [`Store::serve_blocked_lists`]).
    ready_lists: RefCell<Vec<String>>,
    /// The keys in `ready_lists`, so marking one is not a scan.
    ready_set: RefCell<HashSet<String, RandomState>>,
    /// List changes made for blocked `BLPOP`s, and keys dropped on access
    /// because they had expired, not yet taken by
    /// [`Store::take_list_effects`].
    list_effects: RefCell<ListEffects>,
    /// The ID of the next blocked `BLPOP`.
    next_list_wait: Cell<u64>,
    /// Counts changes to the keyspace, except those made in serving
    /// blocked `BLPOP`s, while `serving` is set, other than keys dropped on
    /// expiry: an element popped for a
    /// waiter is put back only if its list has not changed since (see
    /// [`InFlight::changed_at`]).
    changes: Cell<u64>,
    serving: Cell<bool>,
    /// The lists with elements popped for waiters not yet taken.
    in_flight: RefCell<Map<String, InFlight>>,
    /// The position of the next pop for a waiter in the order of the pops
    /// from its key (see `blocked_lists::Served::pop`).
    next_pop: Cell<u64>,
    /// The [`Store::changes`] count when the last [`ListEffect::Returned`]
    /// was recorded, so the next element put back can join it only if
    /// nothing changed since.
    returned_effect_at: Cell<u64>,
    /// Blocked `XREAD`s, by key rather than by stream, so a reader waiting
    /// on a missing, deleted or expired stream wakes once it is created.
    /// Each wakes for any entry, and reads again only if a key that was
    /// signalled still holds a stream.
    stream_waiters: RefCell<Map<String, StreamWaiters>>,
    /// The ID of the next blocked `XREAD`.
    next_stream_wait: Cell<u64>,
    /// Keys a client's write signalled while an `XREAD` waits on them, in
    /// the order they were signalled, not yet served (see
    /// [`Store::serve_blocked_lists`]).
    ready_streams: RefCell<Vec<String>>,
    /// The keys in `ready_streams`, so marking one is not a scan.
    ready_stream_set: RefCell<HashSet<String, RandomState>>,
    /// Keys the leader's writes signalled for blocked `XREAD`s since its
    /// command began (see [`Store::end_leader_command`]).
    leader_signalled: RefCell<Vec<String>>,
    /// The `WATCH`es of each key.
    watchers: RefCell<Map<String, Vec<Watch>>>,
    /// Streams that may hold IDMP IIDs, which [`Store::expire_idmp`]
    /// visits, as Redis' `stream_idmp_keys`. A key deleted, overwritten or
    /// emptied of IIDs leaves at the next visit.
    pub(super) idmp_keys: RefCell<HashSet<Key, RandomState>>,
    /// This database's index among the server's databases.
    index: usize,
    /// Whether this database is listed in [`Shared::pending`].
    listed: Cell<bool>,
    /// What every database of the server shares. Declared last, so the
    /// lazy-free thread drops after the maps and has nothing left to wait
    /// for.
    shared: Rc<Shared>,
}

/// What the databases of one server share (see [`Databases`]).
#[derive(Default)]
pub(super) struct Shared {
    pub(super) expiry_mode: Cell<ExpiryMode>,
    /// See [`Store::set_command_time`].
    pub(super) command_time: Cell<Option<NonZeroU64>>,
    /// The databases that may have lists ready for blocked `BLPOP`s or
    /// list changes and expiry `DEL`s not yet taken, in the order they
    /// were first listed, so each command visits only those.
    pub(super) pending: RefCell<Vec<usize>>,
    /// Redis' LRU clock: Unix seconds, in 24 bits, as entries keep it for
    /// `OBJECT IDLETIME`. One for the server, as in Redis. Refreshed by
    /// [`Store::update_lru_clock`], as Redis' `serverCron` refreshes its
    /// own, so a lookup reads no clock. Zero until first read.
    pub(super) lru_clock: Cell<u32>,
    /// Drops large removed values off the command thread.
    pub(super) lazy_free: LazyFree,
    /// Changes to the keyspace since the last save, counted as Redis
    /// counts `server.dirty`: see [`Store::dirtied`].
    pub(super) dirty: Cell<u64>,
}

impl Store {
    /// Database `index` of a server whose databases share `shared`.
    pub(super) fn in_server(index: usize, shared: &Rc<Shared>) -> Self {
        Store {
            index,
            shared: Rc::clone(shared),
            ..Self::default()
        }
    }

    /// This database's index among the server's databases.
    #[must_use]
    pub fn index(&self) -> usize {
        self.index
    }

    /// Set up what a snapshot just loaded needs: each key counts as just
    /// accessed, as Redis' `dbAddRDBLoad` stamps it, and its IDMP streams
    /// are tracked.
    fn loaded(&self) {
        let clock = self.lru_clock();
        for (_, entry) in self.entries.borrow().iter() {
            entry.touch(clock);
        }
        self.track_loaded_idmp_keys();
    }

    /// Tracks every stream that holds IIDs, after a snapshot was loaded,
    /// as Redis' `streamKeyLoaded` does.
    fn track_loaded_idmp_keys(&self) {
        let entries = self.entries.borrow();
        let mut keys = self.idmp_keys.borrow_mut();
        keys.clear();
        keys.extend(
            entries
                .iter()
                .filter_map(|(key, entry)| match &entry.value {
                    Value::Stream(stream) if stream.idmp().is_some_and(|idmp| !idmp.is_empty()) => {
                        Some(key.clone())
                    }
                    _ => None,
                }),
        );
    }

    /// Replace this database's keys with `entries`, loaded from a snapshot,
    /// as a replica does on a full resync. Every watched key counts as
    /// modified.
    pub(super) fn replace_entries(&self, entries: HashMap<String, Entry>) {
        let old = std::mem::replace(
            &mut *self.entries.borrow_mut(),
            entries
                .into_iter()
                .map(|(key, data)| (Key::from(key), data))
                .collect(),
        );
        self.free_entries(old);
        for watch in self.watchers.borrow().values().flatten() {
            watch.dirty.set(true);
        }
        self.after_load();
    }

    /// Add the keys of a snapshot to those this database holds, as Redis'
    /// `DEBUG RELOAD NOFLUSH` loads an RDB file over the dataset: with
    /// `replace`, a key in both takes the loaded value, as with `MERGE`.
    ///
    /// # Errors
    /// Returns an error, changing nothing, if a key is in both and
    /// `replace` is not set: Redis' loader stops on a duplicate key.
    ///
    /// Only the keys loaded count as modified, for watchers, waiters and
    /// popped elements, and as just accessed: the others did not change.
    pub(super) fn merge_entries(
        &self,
        loaded: HashMap<String, Entry>,
        replace: bool,
    ) -> Result<()> {
        let mut keys = Vec::with_capacity(loaded.len());
        {
            let mut entries = self.entries.borrow_mut();
            if !replace {
                if let Some(key) = loaded.keys().find(|key| entries.contains_key(key)) {
                    bail!("duplicate key '{key}' in database {}", self.index);
                }
            }
            let clock = self.lru_clock();
            let mut replaced = Vec::new();
            for (key, entry) in loaded {
                self.touch_watchers(&key, false);
                entry.touch(clock);
                keys.push(key.clone());
                if let Some(old) = entries.insert(Key::from(key), entry) {
                    replaced.push(old.value);
                }
            }
            drop(entries);
            for value in replaced {
                self.free_value(value);
            }
        }
        self.track_loaded_idmp_keys();
        self.changed();
        for key in &keys {
            self.list_changed(key);
        }
        self.signal_waiters_on(&keys);
        Ok(())
    }

    /// What a database needs once keys were loaded into it: they count as
    /// changed for propagation and blocked readers.
    fn after_load(&self) {
        self.loaded();
        self.changed();
        self.all_lists_changed();
        self.signal_loaded_waiters();
    }

    /// Replace this database's keys with those of database 0 in an RDB
    /// file, then serve the readers blocked on keys it loaded (see
    /// [`Databases::load_rdb`]).
    ///
    /// # Errors
    /// Returns an error if the RDB cannot be parsed; the store is unchanged.
    #[cfg(test)]
    pub fn load_rdb(&self, rdb: &[u8]) -> Result<Option<usize>> {
        let (mut dbs, stream_db) = rdb::load_dbs(rdb)?;
        self.replace_entries(dbs.remove(&0).unwrap_or_default());
        self.serve_blocked_lists();
        Ok(stream_db)
    }

    /// Signal readers blocked on keys a snapshot just loaded, as Redis'
    /// `dbAdd` signals each key it loads as ready. They are served later,
    /// by [`Store::serve_blocked_lists`], as once the command or the whole
    /// transaction that loaded it has run.
    fn signal_loaded_waiters(&self) {
        let lists: Vec<String> = self.list_waiters.borrow().keys().cloned().collect();
        for key in lists {
            self.mark_list_ready(&key);
        }
        // Every waited key is signalled: one the snapshot did not load as a
        // stream is missing or of another type, which the woken reader
        // skips, as Redis skips a ready key of the wrong type.
        let keys: Vec<String> = self.stream_waiters.borrow().keys().cloned().collect();
        for key in keys {
            self.notify_stream_waiters(&key);
        }
    }

    /// Signal readers blocked on `keys`, which were just loaded over the
    /// dataset, as Redis' `dbAdd` signals each key it loads as ready. They
    /// are served later, as [`Store::signal_loaded_waiters`] says.
    fn signal_waiters_on(&self, keys: &[String]) {
        for key in keys {
            if self.list_waiters.borrow().contains_key(key.as_str()) {
                self.mark_list_ready(key);
            }
        }
        for key in keys {
            if self.stream_waiters.borrow().contains_key(key.as_str()) {
                self.notify_stream_waiters(key);
            }
        }
    }

    /// Add this database to a `DEBUG DIGEST` of every database, as Redis'
    /// `computeDatasetDigest` does: an empty one adds nothing; otherwise
    /// its index is mixed in, so the same keys in another database differ,
    /// then the digest of each key and its value is xored in. Keys that
    /// have expired but are still held count too.
    pub fn add_to_digest(&self, digest: &mut Sha) {
        let entries = self.entries.borrow();
        if entries.len() == 0 {
            return;
        }
        let index = u32::try_from(self.index).unwrap_or(u32::MAX);
        dataset_digest::mix(digest, &index.to_be_bytes());
        for (key, entry) in entries.iter() {
            let mut pair = Sha::default();
            dataset_digest::mix(&mut pair, key.as_bytes());
            dataset_digest::mix_value(&mut pair, entry);
            dataset_digest::xor(digest, &pair);
        }
    }

    /// The `DEBUG DIGEST-VALUE` of `key`: the digest of its value alone,
    /// or all zeros if it is absent. A key that has expired but is still
    /// held counts, as Redis looks it up without expiring it.
    #[must_use]
    pub fn value_digest(&self, key: &str) -> Sha {
        let mut digest = Sha::default();
        if let Some(entry) = self.entries.borrow().get(key) {
            dataset_digest::mix_value(&mut digest, entry);
        }
        digest
    }

    /// This database's keys as they are now, as a leader sends on a full
    /// resync. It copies a key and a pointer per entry, not the values, so
    /// it is cheap enough to take on the command thread; writes after it
    /// leave it unchanged. Expired keys are kept with their expiry, for the
    /// replica to drop when the leader's `DEL` arrives.
    pub(super) fn snapshot_entries(&self) -> Vec<(Key, Entry)> {
        self.entries
            .borrow()
            .iter()
            .map(|(key, entry)| (key.clone(), entry.clone()))
            .collect()
    }

    /// This database alone as a snapshot (see [`Databases::snapshot`]).
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            dbs: vec![(self.index, self.snapshot_entries())],
            stream_db: None,
        }
    }

    #[must_use]
    pub fn to_shared(self) -> Rc<Self> {
        Rc::new(self)
    }

    /// Count `n` changes since the last save, as each Redis command adds
    /// to `server.dirty`: a key for each one `DEL` removes, an element for
    /// each one pushed or popped, a member for each one `ZADD` adds or
    /// updates, and one for a `SET`, an expiry set or removed, an entry
    /// appended, a key moved and so on. Keys dropped on expiry do not
    /// count, nor does what a snapshot load brings.
    pub(super) fn dirtied(&self, n: usize) {
        let dirty = &self.shared.dirty;
        dirty.set(dirty.get().saturating_add(n as u64));
    }

    /// Count a change to the keyspace (see [`Store::changes`]).
    fn changed(&self) {
        if !self.serving.get() {
            self.changes.set(self.changes.get() + 1);
        }
    }

    /// `WATCH key`: set `flag` once `key` changes. A key that had already
    /// expired cannot change under the watch by being dropped: a leader
    /// drops it now, and one still held, as on a replica or a paused
    /// leader, is flagged so its drop is not counted, as Redis'
    /// `watchForKey` does.
    pub fn add_watcher(&self, key: &str, flag: Rc<Cell<bool>>) {
        let expired = self.expire_if_needed(key) && self.entries.borrow().contains_key(key);
        self.watchers
            .borrow_mut()
            .entry(key.to_string())
            .or_default()
            .push(Watch {
                dirty: flag,
                expired: Cell::new(expired),
            });
    }

    /// Whether `key`, watched with `flag`, has expired since it was
    /// watched live, which aborts `EXEC` as Redis' `isWatchedKeyExpired`
    /// does.
    #[must_use]
    pub fn watched_key_expired(&self, key: &str, flag: &Rc<Cell<bool>>) -> bool {
        let watched_live = self.watchers.borrow().get(key).is_some_and(|list| {
            list.iter()
                .any(|watch| Rc::ptr_eq(&watch.dirty, flag) && !watch.expired.get())
        });
        watched_live
            && self
                .entries
                .borrow()
                .get(key)
                .is_some_and(|entry| self.expired(entry))
    }

    pub fn remove_watcher(&self, key: &str, flag: &Rc<Cell<bool>>) {
        let mut watchers = self.watchers.borrow_mut();
        let Some(list) = watchers.get_mut(key) else {
            return;
        };
        list.retain(|watch| !Rc::ptr_eq(&watch.dirty, flag));
        if list.is_empty() {
            watchers.remove(key);
        }
    }

    /// Set how expired keys are treated, in every database of the server,
    /// and return the previous mode.
    pub fn set_expiry_mode(&self, mode: ExpiryMode) -> ExpiryMode {
        self.shared.expiry_mode.replace(mode)
    }

    pub(super) fn expiry_mode(&self) -> ExpiryMode {
        self.shared.expiry_mode.get()
    }

    /// Whether `entry` counts as expired in the current mode.
    pub(super) fn expired(&self, entry: &Entry) -> bool {
        self.expiry_mode() != ExpiryMode::Ignore && entry.is_expired(self.now_ms())
    }

    /// List this database in [`Shared::pending`], once.
    fn list_pending(&self) {
        if !self.listed.replace(true) {
            self.shared.pending.borrow_mut().push(self.index);
        }
    }

    /// The time, in Unix milliseconds, that expiry is judged at and
    /// relative times count from: the command's time while one is set
    /// (see [`Store::set_command_time`]), and the clock's otherwise.
    #[must_use]
    pub fn now_ms(&self) -> u64 {
        self.shared
            .command_time
            .get()
            .unwrap_or_else(|| unix_millis(SystemTime::now()))
            .get()
    }

    /// Set the time the running command runs at, as Redis'
    /// `commandTimeSnapshot`, or clear it with `None`, and return the
    /// previous one. While it is set, every expiry check and relative
    /// time uses it, in every database of the server, so a key live when
    /// the command began stays live to its end, and propagating the
    /// command stays consistent.
    pub fn set_command_time(&self, time: Option<NonZeroU64>) -> Option<NonZeroU64> {
        self.shared.command_time.replace(time)
    }

    /// The clock's time in Unix milliseconds, for
    /// [`Store::set_command_time`].
    #[must_use]
    pub fn clock_ms() -> NonZeroU64 {
        unix_millis(SystemTime::now())
    }

    /// Record that `key` was dropped because it had expired. Its watches
    /// see it gone even if a write put a new value in its place, as Redis
    /// deletes the key before the write recreates it. An element popped
    /// from it for a waiter stays popped, even if the drop happens while
    /// serving `BLPOP`s, as Redis has propagated its `DEL`.
    pub(super) fn expired_dropped(&self, key: &str) {
        self.changes.set(self.changes.get() + 1);
        self.list_replaced(key);
        self.touch_watchers(key, true);
        self.list_pending();
        let mut lists = self.list_effects.borrow_mut();
        let at = lists.effects.len();
        lists.expired.push((at, key.to_owned()));
    }

    /// Whether `key` holds an entry that has expired. Only a leader
    /// (`ExpiryMode::Drop`) removes it; a replica hides it until the
    /// leader's `DEL`.
    pub(super) fn expire_if_needed(&self, key: &str) -> bool {
        let expired = self
            .entries
            .borrow()
            .get(key)
            .is_some_and(|entry| self.expired(entry));
        if expired && self.expiry_mode() == ExpiryMode::Drop {
            let entry = self.entries.borrow_mut().remove(key);
            if let Some(entry) = entry {
                self.free_value(entry.value);
            }
            self.expired_dropped(key);
        }
        expired
    }

    /// The entry at `key`, or `None` if it is absent or has expired. As
    /// Redis' `lookupKey`, it counts as an access for `OBJECT IDLETIME`.
    pub(super) fn live(&self, key: &str) -> Option<Ref<'_, Entry>> {
        let entry = self.live_untouched(key)?;
        entry.touch(self.lru_clock());
        Some(entry)
    }

    /// [`Store::live`] without counting an access, as Redis' lookups with
    /// `LOOKUP_NOTOUCH`, such as `TYPE`'s and `EXISTS`'s.
    pub(super) fn live_untouched(&self, key: &str) -> Option<Ref<'_, Entry>> {
        if self.expire_if_needed(key) {
            return None;
        }
        Ref::filter_map(self.entries.borrow(), |entries| entries.get(key)).ok()
    }

    /// See [`Store::lru_clock`]: `LRU_CLOCK_MAX` in Redis.
    pub(super) const LRU_CLOCK_MAX: u32 = (1 << 24) - 1;

    /// Refresh the LRU clock from the system clock. The server does it
    /// every 100 ms, as Redis' `serverCron` does at its default `hz`.
    pub fn update_lru_clock(&self) {
        let seconds = unix_millis(SystemTime::now()).get() / 1000;
        let clock = u32::try_from(seconds & u64::from(Self::LRU_CLOCK_MAX)).unwrap_or(0);
        self.shared.lru_clock.set(clock);
    }

    /// The LRU clock entries are stamped with when looked up.
    pub(super) fn lru_clock(&self) -> u32 {
        if self.shared.lru_clock.get() == 0 {
            self.update_lru_clock();
        }
        self.shared.lru_clock.get()
    }

    /// How many seconds ago `entry` was last looked up, as Redis'
    /// `estimateObjectIdleTime`, which allows for the clock wrapping.
    fn idle_seconds(&self, entry: &Entry) -> u64 {
        let now = self.lru_clock();
        let then = entry.lru();
        if now >= then {
            u64::from(now - then)
        } else {
            u64::from(now) + u64::from(Self::LRU_CLOCK_MAX - then)
        }
    }

    /// `TOUCH`: how many of `keys` exist and have not expired, counting a
    /// key once for each time it is named, as Redis does. Unlike `EXISTS`,
    /// each counts as an access for `OBJECT IDLETIME`.
    #[must_use]
    pub fn touch(&self, keys: &[&str]) -> usize {
        keys.iter().filter(|key| self.live(key).is_some()).count()
    }

    /// `EXISTS`: how many of `keys` exist and have not expired, counting a
    /// key once for each time it is named, as Redis does.
    #[must_use]
    pub fn exists(&self, keys: &[&str]) -> usize {
        keys.iter()
            .filter(|key| self.live_untouched(key).is_some())
            .count()
    }

    /// `DEL`: remove `keys`, and return how many existed and had not
    /// expired.
    pub fn del(&self, keys: &[&str]) -> usize {
        // Even for absent keys: a key a served pop emptied must not come
        // back after a `DEL` of it.
        self.changed();
        let mut removed = 0;
        for key in keys {
            self.list_changed(key);
            let entry = self.entries.borrow_mut().remove(key);
            if let Some(entry) = entry {
                // An expired key's watches are touched once, by
                // `expired_dropped`, so a watch taken after it expired sees
                // only its drop.
                if !self.expired(&entry) {
                    self.notify_watchers(key);
                    removed += 1;
                } else if self.expiry_mode() != ExpiryMode::Ignore {
                    // As Redis expires the key first: its `DEL` reaches
                    // replicas and the AOF even when this `DEL` removed
                    // nothing live, and so is not propagated itself. Also
                    // under `Hide`, which a leader takes while `CLIENT
                    // PAUSE` holds writes, as Redis' writes delete expired
                    // keys even then; replicas take no writes from clients.
                    self.expired_dropped(key);
                }
                self.free_value(entry.value);
            }
        }
        self.dirtied(removed);
        removed
    }

    /// Count a change to `key` and touch its watches (see [`Watch::touch`]).
    pub fn notify_watchers(&self, key: &str) {
        self.changed();
        self.list_changed(key);
        let gone = !self.entries.borrow().contains_key(key);
        self.touch_watchers(key, gone);
    }

    fn touch_watchers(&self, key: &str, gone: bool) {
        if let Some(list) = self.watchers.borrow().get(key) {
            for watch in list {
                watch.touch(gone);
            }
        }
    }

    #[must_use]
    pub fn db_size(&self) -> usize {
        self.entries.borrow().len()
    }

    /// How many keys this database holds, and how many of them have an
    /// expiry, expired ones included, for `INFO keyspace`.
    #[must_use]
    pub fn keyspace_counts(&self) -> (usize, usize) {
        let entries = self.entries.borrow();
        let expires = entries
            .values()
            .filter(|entry| entry.expiry.is_some())
            .count();
        (entries.len(), expires)
    }

    /// Remove every key, freeing them before returning, as `FLUSHDB SYNC`
    /// does. It does not wait for values already queued for the background
    /// thread. As in Redis, watchers of keys that existed count as modified.
    pub fn flush(&self) {
        drop(self.empty());
    }

    /// Remove every key and free them in the background, as `FLUSHDB
    /// ASYNC` does. The keyspace is empty as soon as this returns.
    pub fn flush_async(&self) {
        let emptied = self.empty();
        self.free_entries(emptied);
    }

    /// `SWAPDB`: swap this database's keys with those of `other`, as Redis'
    /// `dbSwapDatabases` does. Watchers, blocked clients and the changes
    /// not yet propagated stay with each database, as clients stay in the
    /// database they selected. A watched key counts as modified if it is
    /// in its database before the swap, or is live in the other one, as in
    /// Redis' `touchAllWatchedKeysInDb`. Then each key a blocked `BLPOP` or
    /// `XREAD` waits on that now exists is signalled, as Redis'
    /// `scanDatabaseForReadyKeys` does.
    pub fn swap_with(&self, other: &Store) {
        if std::ptr::eq(self, other) {
            return;
        }
        self.touch_watchers_replaced_by(other);
        other.touch_watchers_replaced_by(self);
        std::mem::swap(
            &mut *self.entries.borrow_mut(),
            &mut *other.entries.borrow_mut(),
        );
        std::mem::swap(
            &mut *self.idmp_keys.borrow_mut(),
            &mut *other.idmp_keys.borrow_mut(),
        );
        for store in [self, other] {
            // The lists hold other elements now, so no element popped for a
            // waiter goes back, and the runs put back end.
            store.changed();
            store.all_lists_changed();
            store.signal_waited_keys_present();
        }
    }

    /// Touch the watches of each key watched here that is in this database
    /// or in `other`, which is about to replace its keys, as Redis'
    /// `touchAllWatchedKeysInDb`: a key replaced by an expired one is no
    /// change, and is then watched as expired.
    fn touch_watchers_replaced_by(&self, other: &Store) {
        let entries = self.entries.borrow();
        let replacing = other.entries.borrow();
        for (key, list) in self.watchers.borrow().iter() {
            let here = entries.contains_key(key.as_str());
            let incoming = replacing.get(key.as_str());
            let incoming_expired = incoming.is_some_and(|entry| other.expired(entry));
            if !here && incoming.is_none() {
                continue;
            }
            for watch in list {
                if watch.expired.get() {
                    if incoming.is_none() {
                        watch.expired.set(false);
                        continue;
                    }
                    if incoming_expired {
                        continue;
                    }
                } else if !here && incoming_expired {
                    watch.expired.set(true);
                    continue;
                }
                watch.dirty.set(true);
            }
        }
    }

    /// Signal each key a blocked `BLPOP` or `XREAD` waits on that holds a
    /// value, of whatever type: a waiter checks the type when it runs.
    fn signal_waited_keys_present(&self) {
        let present = |waited: Vec<String>| -> Vec<String> {
            let entries = self.entries.borrow();
            waited
                .into_iter()
                .filter(|key| entries.contains_key(key.as_str()))
                .collect()
        };
        let lists = present(self.list_waiters.borrow().keys().cloned().collect());
        for key in lists {
            self.mark_list_ready(&key);
        }
        let streams = present(self.stream_waiters.borrow().keys().cloned().collect());
        for key in streams {
            self.notify_stream_waiters(&key);
        }
    }

    /// `MOVE`: move `key`, with its expiry, to `dst`, unless it is missing
    /// here or already in `dst`, where an expired key is dropped first, as
    /// Redis' `moveCommand` looks both up for a write. Returns whether it
    /// moved. Watchers of the key in both databases count it as modified,
    /// and a client blocked on it in `dst` is signalled, as Redis' `dbAdd`
    /// does.
    pub fn move_to(&self, key: &str, dst: &Store) -> bool {
        if std::ptr::eq(self, dst) || self.live(key).is_none() || dst.live(key).is_some() {
            return false;
        }
        let Some(entry) = self.entries.borrow_mut().remove(key) else {
            return false;
        };
        self.notify_watchers(key);
        let (is_list, is_stream) = match &entry.value {
            Value::List(_) => (true, false),
            Value::Stream(_) => (false, true),
            _ => (false, false),
        };
        // As Redis' `streamKeyLoaded`, the stream's IIDs expire in `dst`.
        if self.idmp_keys.borrow_mut().remove(key) {
            dst.idmp_keys.borrow_mut().insert(Key::from(key));
        }
        let old = dst.entries.borrow_mut().insert(Key::from(key), entry);
        if let Some(old) = old {
            // An expired key a replica or the AOF still held.
            dst.free_value(old.value);
        }
        dst.notify_watchers(key);
        if is_list {
            dst.mark_list_ready(key);
        }
        if is_stream {
            dst.notify_stream_waiters(key);
        }
        self.dirtied(1);
        true
    }

    /// Swap in an empty keyspace, touch the watches of keys that existed
    /// (see [`Watch::touch`]), and return the old keyspace for the caller
    /// to free.
    fn empty(&self) -> Keyspace {
        let emptied = std::mem::take(&mut *self.entries.borrow_mut());
        self.changed();
        // Every key counts, expired or not, as Redis' `emptyData` counts.
        self.dirtied(emptied.len());
        self.all_lists_changed();
        for (key, list) in self.watchers.borrow().iter() {
            if emptied.contains_key(key.as_str()) {
                for watch in list {
                    watch.touch(true);
                }
            }
        }
        emptied
    }

    /// Drop `value`, which has left the keyspace, in the background if it
    /// is large. Redis does the same for deleted, overwritten and expired
    /// keys when lazy freeing is on.
    pub(super) fn free_value(&self, value: Value) {
        self.shared.lazy_free.free_value(value);
    }

    /// Drop a whole keyspace that has been swapped out. A large one goes to
    /// the background as one piece, like Redis' `emptyDbAsync`; a small one
    /// is freed entry by entry, so only its large values leave the thread.
    fn free_entries(&self, entries: Keyspace) {
        if entries.len() > LAZYFREE_THRESHOLD {
            self.shared.lazy_free.free(entries);
        } else {
            for (_, entry) in entries {
                self.free_value(entry.value);
            }
        }
    }

    /// `KEYS`: the live keys that match `pattern`, with Redis' rules (see
    /// [`string_match`]).
    #[must_use]
    pub fn keys(&self, pattern: &[u8]) -> Vec<String> {
        // As Redis, `*` skips the matcher, which alone would not match an
        // empty key.
        let all = pattern == b"*";
        let mut expired = Vec::new();
        let mut matched = Vec::new();

        let mut entries = self.entries.borrow_mut();
        let drop_expired = self.expiry_mode() == ExpiryMode::Drop;
        for (key, data) in entries.iter() {
            if self.expired(data) {
                if drop_expired {
                    expired.push(key.clone());
                }
            } else if all || string_match(pattern, key.as_bytes(), false) {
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

        matched
    }

    #[must_use]
    pub fn type_(&self, key: &str) -> String {
        let Some(entry) = self.live_untouched(key) else {
            return "none".into();
        };
        entry.value.type_name().into()
    }

    /// `RENAME`, or with `nx` `RENAMENX`: move the value at `from` to `to`,
    /// with its expiry, replacing what `to` holds unless `nx`. Returns
    /// whether it moved, which a rename of a key to itself does not, nor
    /// `RENAMENX` onto a key that exists. As Redis, it touches watchers of
    /// both keys, wakes clients blocked on `to`, and counts the moved key
    /// as just accessed.
    ///
    /// # Errors
    /// Returns `NoSuchKey` if `from` is absent or has expired.
    pub fn rename(&self, from: &str, to: &str, nx: bool) -> Result<bool> {
        if self.live(from).is_none() {
            bail!(RedisError::NoSuchKey);
        }
        if from == to {
            return Ok(false);
        }
        // Looked up first, so a `to` that has expired is dropped, and its
        // `DEL` propagated, before the rename.
        if self.live(to).is_some() && nx {
            return Ok(false);
        }
        let Some(mut entry) = self.entries.borrow_mut().remove(from) else {
            unreachable!("the key was just found");
        };
        self.notify_watchers(from);
        entry.raw = entry.is_raw_string(from);
        self.add_moved(to, entry);
        self.dirtied(1);
        Ok(true)
    }

    /// `COPY`: copy the value at `from` to `to` in the database `into`,
    /// which may be this one, with its expiry, replacing what `to` holds
    /// only if `replace`. Returns whether it copied. The copy shares the
    /// value until either is written, as every stored container is
    /// copy-on-write.
    pub fn copy(&self, from: &str, into: &Store, to: &str, replace: bool) -> bool {
        let Some(mut entry) = self.live(from).map(|entry| entry.clone()) else {
            return false;
        };
        if into.live(to).is_some() && !replace {
            return false;
        }
        entry.raw = entry.is_raw_string(from);
        into.add_moved(to, entry);
        self.dirtied(1);
        true
    }

    /// Store `entry`, which `RENAME` or `COPY` made, at `key`, as Redis'
    /// `dbAddInternal`: it counts as just accessed, wakes the clients
    /// blocked on the key for its type, and a stream with IDMP IIDs is
    /// tracked under its new name. Watchers of `key` count it modified.
    fn add_moved(&self, key: &str, entry: Entry) {
        entry.touch(self.lru_clock());
        let (list, stream, idmp) = match &entry.value {
            Value::List(_) => (true, false, false),
            Value::Stream(stream) => (
                false,
                true,
                stream.idmp().is_some_and(|idmp| !idmp.is_empty()),
            ),
            _ => (false, false, false),
        };
        let old = self.entries.borrow_mut().insert(Key::from(key), entry);
        if let Some(old) = old {
            self.free_value(old.value);
        }
        self.notify_watchers(key);
        if idmp {
            self.idmp_keys.borrow_mut().insert(Key::from(key));
        }
        if list {
            self.mark_list_ready(key);
        }
        if stream {
            self.notify_stream_waiters(key);
        }
    }

    /// `SCAN`: visit keys from `cursor`, as [`ShardMap::scan`] does, until
    /// about `count` were looked at, and return the next cursor with the
    /// live keys among them that match `pattern` and, if given, hold the
    /// type named `type_`. As Redis, a key is matched before it is checked
    /// for expiry, and a leader drops a matched key that expired.
    pub fn scan(
        &self,
        cursor: u64,
        count: usize,
        pattern: Option<&[u8]>,
        type_: Option<&str>,
    ) -> (u64, Vec<String>) {
        let mut keys = Vec::new();
        let mut expired = Vec::new();
        let drop_expired = self.expiry_mode() == ExpiryMode::Drop;
        // As Redis, which walks at most ten buckets per key asked for.
        let shards = count.saturating_mul(10).saturating_add(1);
        let next = self
            .entries
            .borrow()
            .scan(cursor, count, shards, |key, entry| {
                if pattern.is_some_and(|pattern| !string_match(pattern, key.as_bytes(), false)) {
                    return;
                }
                if self.expired(entry) {
                    if drop_expired {
                        expired.push(key.clone());
                    }
                    return;
                }
                if type_.is_some_and(|type_| type_ != entry.value.type_name()) {
                    return;
                }
                keys.push(key.to_string());
            });
        for key in &expired {
            self.expire_if_needed(key);
        }
        (next, keys)
    }

    /// `OBJECT ENCODING`: the name of Redis' encoding for the value at
    /// `key`, or `None` if it is absent or has expired. Not an access.
    #[must_use]
    pub fn object_encoding(&self, key: &str) -> Option<&'static str> {
        let entry = self.live_untouched(key)?;
        Some(match &entry.value {
            Value::String(_) => entry.string_encoding(key),
            Value::List(list) => list.encoding(),
            Value::SortedSet(set) => set.encoding(),
            Value::Stream(_) => "stream",
        })
    }

    /// `OBJECT IDLETIME`: the seconds since the key was last looked up, or
    /// `None` if it is absent or has expired. Not an access.
    #[must_use]
    pub fn object_idletime(&self, key: &str) -> Option<u64> {
        let entry = self.live_untouched(key)?;
        Some(self.idle_seconds(&entry))
    }

    /// What `DEBUG OBJECT` reports of the value at `key`, or `None` if it
    /// is absent or has expired. Not an access.
    ///
    /// # Errors
    /// Returns an error if a stream ID does not fit the RDB format.
    pub fn debug_object(&self, key: &str) -> Result<Option<DebugObject>> {
        let Some(entry) = self.live_untouched(key) else {
            return Ok(None);
        };
        let encoding = match &entry.value {
            Value::String(_) => entry.string_encoding(key),
            Value::List(list) => list.encoding(),
            Value::SortedSet(set) => set.encoding(),
            Value::Stream(_) => "stream",
        };
        // A `DUMP` payload is the RDB value after its type byte, then a
        // 2-byte version and an 8-byte checksum.
        let serialized_len = rdb::dump(&entry.value)?.len().saturating_sub(11);
        let quicklist = match &entry.value {
            Value::List(list) => list.quicklist_stats(),
            _ => None,
        };
        Ok(Some(DebugObject {
            encoding,
            serialized_len,
            lru: entry.lru(),
            idle_seconds: self.idle_seconds(&entry),
            quicklist,
        }))
    }

    /// The nodes of the list at `key` as Redis would hold them, each as its
    /// number of elements and whether it is plain, or `None` if `key` holds
    /// no list. Not an access.
    #[must_use]
    pub fn list_layout(&self, key: &str) -> Option<Vec<(usize, bool)>> {
        match &self.live_untouched(key)?.value {
            Value::List(list) => Some(list.node_layout()),
            _ => None,
        }
    }

    /// Whether `key` exists and has not expired, as `OBJECT` looks it up:
    /// not an access.
    #[must_use]
    pub fn object_exists(&self, key: &str) -> bool {
        self.live_untouched(key).is_some()
    }

    /// The expiry of `key` in Unix milliseconds, looked up as `EXPIRE`
    /// looks keys up: `None` if the key is absent or has expired, and
    /// `Some(None)` if it has no expiry.
    #[must_use]
    pub fn expiry(&self, key: &str) -> Option<Option<u64>> {
        self.live(key)
            .map(|entry| entry.expiry.map(NonZeroU64::get))
    }

    /// [`Store::expiry`] as `TTL` looks keys up: not an access, as with
    /// Redis' `LOOKUP_NOTOUCH`.
    #[must_use]
    pub fn expiry_untouched(&self, key: &str) -> Option<Option<u64>> {
        self.live_untouched(key)
            .map(|entry| entry.expiry.map(NonZeroU64::get))
    }

    /// Make `key` expire at `when`, in Unix milliseconds, if it holds an
    /// entry. A time at or before 1970 is kept as 1 ms, which has passed
    /// too. Watchers count the key as modified, even if the expiry is the
    /// same, as in Redis.
    pub fn expire_at(&self, key: &str, when: i64) {
        let when = u64::try_from(when)
            .ok()
            .and_then(NonZeroU64::new)
            .unwrap_or(NonZeroU64::MIN);
        let set = match self.entries.borrow_mut().get_mut(key) {
            Some(entry) => {
                entry.expiry = Some(when);
                true
            }
            None => false,
        };
        if set {
            self.notify_watchers(key);
            self.dirtied(1);
        }
    }

    /// `PERSIST`: remove the expiry of `key`, if it is live and has one.
    /// Returns whether it did.
    pub fn persist(&self, key: &str) -> bool {
        // Looked up as an access, as Redis' `lookupKeyWrite`.
        if self.live(key).is_none() {
            return false;
        }
        let removed = self
            .entries
            .borrow_mut()
            .get_mut(key)
            .and_then(|entry| entry.expiry.take())
            .is_some();
        if removed {
            self.notify_watchers(key);
            self.dirtied(1);
        }
        removed
    }

    /// `RANDOMKEY`: a key picked at random, or `None` if there are none.
    /// It starts at a random key and walks on, wrapping around, to the
    /// first live one, so one call visits each key at most once. As in
    /// Redis, a leader drops the expired keys it passes, while a replica,
    /// which keeps expired keys until the leader's `DEL`, returns an
    /// expired key only if no key is live.
    #[must_use]
    pub fn random_key(&self) -> Option<String> {
        let drop_expired = self.expiry_mode() == ExpiryMode::Drop;
        let mut expired = Vec::new();
        let picked = {
            let entries = self.entries.borrow();
            let start = random_below(entries.len())?;
            let mut walk = entries.iter().skip(start).chain(entries.iter().take(start));
            let live = walk.find_map(|(key, entry)| {
                if !self.expired(entry) {
                    return Some(key.to_string());
                }
                if drop_expired {
                    expired.push(key.clone());
                }
                None
            });
            live.or_else(|| {
                (!drop_expired)
                    .then(|| entries.keys().nth(start).map(ToString::to_string))
                    .flatten()
            })
        };
        for key in &expired {
            self.expire_if_needed(key);
        }
        picked
    }
}

#[cfg(test)]
mod tests {
    use std::{future::Future, pin::Pin};

    use tokio::time::{Duration, Instant};

    use super::blocked_lists::Popped;
    use super::*;
    use crate::data::stream::{StreamValue, XReadLimits};
    use crate::types::XReadBlockType;

    /// The expired keys [`Store::take_list_effects`] returns, without
    /// their places.
    pub(super) fn expired_keys(store: &Store) -> Vec<String> {
        let expired = store.take_list_effects().expired;
        expired.into_iter().map(|(_, key)| key).collect()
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
    fn exists_and_xlen_treat_an_expired_stream_as_missing() {
        let store = Store::default();
        store.add_stream_entry("s", "1-0", vec![]).unwrap();
        store.set("a", Arc::from(&b"v"[..]), None);
        assert_eq!(store.xlen("s").unwrap(), 1);
        assert_eq!(store.exists(&["s", "s", "a", "missing"]), 3);

        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        store.entries.borrow_mut().get_mut("s").unwrap().expiry =
            Entry::new(Value::List(Arc::default()), past).expiry;
        assert_eq!(store.exists(&["s", "a"]), 1);
        assert_eq!(store.xlen("s").unwrap(), 0);
        // The leader drops it once, and propagates one `DEL`.
        assert_eq!(expired_keys(&store), ["s"]);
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

    /// The key and value of a pop.
    pub(super) fn pair(popped: Option<Popped>) -> Option<(String, String)> {
        popped.map(|popped| (popped.key, popped.value))
    }

    /// A `BLPOP` on `keys` that waits forever, polled until it blocks, so
    /// the test decides when it is dropped.
    pub(super) async fn pending_pop<'a>(
        store: &'a Store,
        keys: &'a [&'a str],
    ) -> Pin<Box<impl Future<Output = Result<Option<Popped>>> + 'a>> {
        let mut pop = Box::pin(store.blpop(keys, 0.0, || Ok(()), Box::new(|| false)));
        assert!(futures::poll!(pop.as_mut()).is_pending());
        pop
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
        let popped =
            futures::executor::block_on(store.blpop(&["b"], 0.0, || Ok(()), Box::new(|| false)))
                .unwrap();
        let popped = pair(popped);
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

    /// The entry IDs `XREAD` returned for the first occurrence of `key`.
    pub(super) fn entry_ids(read: &[(&str, StreamValue)], key: &str) -> Vec<String> {
        let (_, entries) = read.iter().find(|(k, _)| *k == key).expect("key in reply");
        entries.iter().map(|(id, _)| id.to_string()).collect()
    }

    /// Block an `XREAD` on `key` from `start`, then run `write`; return the
    /// IDs it read, or `None` if it is still blocked.
    pub(super) async fn read_after(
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
                        XReadLimits::default(),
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
        leader.set("str", Arc::from(&b"v"[..]), None);
        let rdb = leader.snapshot().into_rdb(&AtomicBool::new(false)).unwrap();

        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                // A reader of a loaded stream and of a key the snapshot
                // loads as a string runs again for the stream, and fails,
                // as in Redis.
                let failed = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[("str", "0"), ("t", "0")],
                                XReadBlockType::WaitIndefinitely,
                                XReadLimits::default(),
                                || Ok(()),
                            )
                            .await
                            .err()
                            .map(|e| e.to_string())
                    }
                });
                let popped = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        pair(
                            store
                                .blpop(&["l"], 0.0, || Ok(()), Box::new(|| false))
                                .await
                                .unwrap(),
                        )
                    }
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
                                XReadLimits::default(),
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
                let failed = tokio::time::timeout(Duration::from_secs(1), failed)
                    .await
                    .expect("XREAD still blocked");
                assert_eq!(failed.unwrap(), Some(RedisError::WrongType.to_string()));
                let popped = tokio::time::timeout(Duration::from_secs(1), popped)
                    .await
                    .expect("BLPOP still blocked")
                    .unwrap();
                assert_eq!(popped, Some(("l".to_owned(), "a".to_owned())));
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
        assert_eq!(store.keys(b"*"), Vec::<String>::new());
        assert_eq!(store.type_("k"), "none");
        assert_eq!(store.db_size(), 1);

        // The leader's next write finds it, as the leader did.
        store.set_expiry_mode(ExpiryMode::Ignore);
        assert_eq!(store.incr_by("k", 1).unwrap(), 11);

        // A leader drops it and records the drop.
        store.set_expiry_mode(ExpiryMode::Drop);
        assert!(!read(&store));
        assert_eq!(store.db_size(), 0);
        assert_eq!(expired_keys(&store), ["k"]);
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
        assert_eq!(expired_keys(&store), ["l"]);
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
            .insert(Key::from(key), Entry::with_expiry(value, expiry));
    }

    #[test]
    fn overwriting_or_deleting_a_large_value_frees_it_in_the_background() {
        let store = Store::default();
        insert(&store, "k", big_list(), None);
        store.set("k", Arc::from(&b"v"[..]), None);
        assert!(store.shared.lazy_free.is_started());

        let store = Store::default();
        insert(&store, "k", big_list(), None);
        assert_eq!(store.del(&["k"]), 1);
        assert!(store.shared.lazy_free.is_started());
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
        assert!(!store.shared.lazy_free.is_started());
    }

    #[test]
    fn expired_large_values_are_freed_in_the_background() {
        let expired = Some(NonZeroU64::MIN);
        // Each way an expired key leaves the keyspace on access.
        let paths: [fn(&Store); 4] = [
            |store| assert!(store.with_string("k", |rec| rec.is_none()).unwrap()),
            |store| assert_eq!(store.keys(b"*"), Vec::<String>::new()),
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
            assert!(store.shared.lazy_free.is_started());
            assert_eq!(expired_keys(&store), ["k"]);
        }
    }

    #[test]
    fn a_replica_keeps_expired_values_until_the_leader_deletes_them() {
        let store = Store::default();
        store.set_expiry_mode(ExpiryMode::Hide);
        insert(&store, "k", big_list(), Some(NonZeroU64::MIN));
        assert_eq!(store.lpop("k", 1).unwrap(), Vec::<String>::new());
        assert_eq!(store.db_size(), 1);
        assert!(!store.shared.lazy_free.is_started());
    }

    #[test]
    fn flushall_async_hands_off_a_large_keyspace() {
        let store = Store::default();
        for i in 0..=LAZYFREE_THRESHOLD {
            store.set(&i.to_string(), Arc::from(&b"v"[..]), None);
        }
        let flag = Rc::new(Cell::new(false));
        store.add_watcher("0", flag.clone());
        store.flush_async();
        assert_eq!(store.db_size(), 0);
        assert!(flag.get());
        assert!(store.shared.lazy_free.is_started());
    }

    #[test]
    fn flushall_async_frees_a_small_keyspace_inline() {
        let store = Store::default();
        store.set("k", Arc::from(&b"v"[..]), None);
        store.flush_async();
        assert_eq!(store.db_size(), 0);
        assert!(!store.shared.lazy_free.is_started());
    }

    #[test]
    fn flushall_sync_frees_inline() {
        let store = Store::default();
        insert(&store, "k", big_list(), None);
        store.flush();
        assert_eq!(store.db_size(), 0);
        assert!(!store.shared.lazy_free.is_started());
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
        store.incr_by("s", 1).unwrap();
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
            (&entries["l"].value, &snapshot.dbs[0].1[0].1.value)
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
            (&entries["l"].value, &snapshot.dbs[0].1[0].1.value)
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
        let Value::SortedSet(taken) = &snapshot.dbs[0].1[0].1.value else {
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
            (&entries["z"].value, &snapshot.dbs[0].1[0].1.value)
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

    pub(super) fn expiry_of(store: &Store, key: &str) -> Option<NonZeroU64> {
        store.entries.borrow()[key].expiry
    }

    #[test]
    fn rename_and_copy_keep_the_expiry() {
        let store = Store::default();
        let later = SystemTime::now() + std::time::Duration::from_secs(100);
        store.set("a", Arc::from(&b"v"[..]), Some(later));
        let expiry = expiry_of(&store, "a");
        assert!(expiry.is_some());
        assert!(store.copy("a", &store, "b", false));
        assert!(store.rename("a", "c", false).unwrap());
        assert_eq!(expiry_of(&store, "b"), expiry);
        assert_eq!(expiry_of(&store, "c"), expiry);
        // The destination's own expiry goes with what it held.
        store.set("d", Arc::from(&b"v"[..]), None);
        assert!(store.rename("d", "c", false).unwrap());
        assert_eq!(expiry_of(&store, "c"), None);
        assert!(store.copy("b", &store, "c", true));
        assert_eq!(expiry_of(&store, "c"), expiry);
    }

    #[test]
    fn rename_touches_watchers_of_both_keys_and_copy_of_the_destination() {
        let store = Store::default();
        let watch = |key| {
            let flag = Rc::new(Cell::new(false));
            store.add_watcher(key, Rc::clone(&flag));
            flag
        };
        store.set("a", Arc::from(&b"v"[..]), None);
        let (a, b) = (watch("a"), watch("b"));
        assert!(store.copy("a", &store, "b", false));
        assert!(!a.get());
        assert!(b.get());
        let (a, c) = (watch("a"), watch("c"));
        assert!(store.rename("a", "c", false).unwrap());
        assert!(a.get());
        assert!(c.get());
        // Neither touches anything when it moves nothing.
        let (b, c) = (watch("b"), watch("c"));
        assert!(!store.rename("b", "c", true).unwrap());
        assert!(!store.copy("b", &store, "c", false));
        assert!(!store.rename("b", "b", false).unwrap());
        assert!(!b.get());
        assert!(!c.get());
    }

    /// A reader already blocked on the destination is served by a list or
    /// stream renamed or copied there, or copied there from another
    /// database, as Redis signals the key ready.
    #[tokio::test]
    async fn a_list_or_stream_moved_or_copied_serves_a_blocked_reader() {
        for how in ["rename", "copy", "copy from another database"] {
            let store = Rc::new(Store::default());
            let other = Store::default();
            let source = if how == "copy from another database" {
                &other
            } else {
                &*store
            };
            let move_to_dst = |store: &Store| match how {
                "rename" => assert!(store.rename("src", "dst", false).unwrap()),
                _ => assert!(source.copy("src", store, "dst", false)),
            };
            let pop = pending_pop(&store, &["dst"]).await;
            source.rpush("src", &["a", "b"]).unwrap();
            move_to_dst(&store);
            store.serve_blocked_lists();
            let mut pop = pop;
            let std::task::Poll::Ready(popped) = futures::poll!(pop.as_mut()) else {
                panic!("the blocked BLPOP was not served ({how})");
            };
            let popped = popped.unwrap().unwrap();
            assert_eq!((popped.key.as_str(), popped.value.as_str()), ("dst", "a"));
            assert!(popped.served, "{how}");
            store.del(&["src", "dst"]);
            source.del(&["src"]);

            let fields = vec![("f".into(), "v".to_owned())];
            tokio::task::LocalSet::new()
                .run_until(async {
                    let read = read_after(&store, "dst", "$", || {
                        source.add_stream_entry("src", "1-1", fields).unwrap();
                        move_to_dst(&store);
                    })
                    .await;
                    assert_eq!(read, Some(vec!["1-1".to_owned()]), "{how}");
                })
                .await;
        }
    }

    #[test]
    fn idletime_counts_from_the_last_lookup_and_allows_for_the_clock_wrapping() {
        let store = Store::default();
        // A clock well clear of wrapping, which is checked on its own.
        store.shared.lru_clock.set(100);
        store.set("k", Arc::from(&b"v"[..]), None);
        let now = store.lru_clock();
        store.entries.borrow()["k"].touch(now.wrapping_sub(5) & Store::LRU_CLOCK_MAX);
        assert_eq!(store.object_idletime("k"), Some(5));
        // Neither `TYPE` nor `OBJECT` counts as an access, a read does.
        assert_eq!(store.type_("k"), "string");
        assert_eq!(store.object_encoding("k"), Some("embstr"));
        assert_eq!(store.exists(&["k"]), 1);
        assert_eq!(store.expiry_untouched("k"), Some(None));
        assert_eq!(store.object_idletime("k"), Some(5));
        assert!(store.with_string("k", |v| v.is_some()).unwrap());
        assert_eq!(store.object_idletime("k"), Some(0));
        // `TOUCH`, `EXPIRE` and `PERSIST` look keys up as accesses, the
        // last even with no expiry to remove.
        let accesses: [&dyn Fn(&Store); 3] = [
            &|store| assert_eq!(store.touch(&["k"]), 1),
            &|store| assert_eq!(store.expiry("k"), Some(None)),
            &|store| assert!(!store.persist("k")),
        ];
        for access in accesses {
            store.entries.borrow()["k"].touch(now.wrapping_sub(5) & Store::LRU_CLOCK_MAX);
            access(&store);
            assert_eq!(store.object_idletime("k"), Some(0));
        }
        // A key last seen just before the clock wrapped.
        store.shared.lru_clock.set(3);
        store.entries.borrow()["k"].touch(Store::LRU_CLOCK_MAX - 1);
        assert_eq!(store.object_idletime("k"), Some(4));
        assert_eq!(store.object_idletime("missing"), None);
    }

    #[test]
    fn a_raw_string_stays_raw_under_a_new_name() {
        let store = Store::default();
        let value: Arc<[u8]> = Arc::from(&[b'v'; 30][..]);
        let long_key = "k".repeat(20);
        store.set(&long_key, Arc::clone(&value), None);
        store.set("e", Arc::clone(&value), None);
        assert_eq!(store.object_encoding(&long_key), Some("raw"));
        assert_eq!(store.object_encoding("e"), Some("embstr"));
        assert!(store.rename(&long_key, "r", false).unwrap());
        assert_eq!(store.object_encoding("r"), Some("raw"));
        // An embstr is checked again against its new name.
        assert!(store.copy("e", &store, &long_key, false));
        assert_eq!(store.object_encoding(&long_key), Some("raw"));
        // A new value is encoded afresh.
        store.set("r", value, None);
        assert_eq!(store.object_encoding("r"), Some("embstr"));
    }

    #[test]
    fn scan_skips_expired_keys_and_a_leader_drops_them() {
        let store = Store::default();
        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        for key in ["live", "gone", "other"] {
            store.set(key, Arc::from(&b"v"[..]), None);
        }
        store.entries.borrow_mut().get_mut("gone").unwrap().expiry =
            Entry::new(Value::List(Arc::default()), past).expiry;
        store.entries.borrow_mut().get_mut("other").unwrap().expiry =
            Entry::new(Value::List(Arc::default()), past).expiry;

        // A replica's client sees none of them, and keeps them.
        store.set_expiry_mode(ExpiryMode::Hide);
        assert_eq!(store.scan(0, 10, None, None), (0, vec!["live".to_owned()]));
        assert_eq!(store.entries.borrow().len(), 3);

        // A leader drops only the expired keys the pattern matched.
        store.set_expiry_mode(ExpiryMode::Drop);
        assert_eq!(store.scan(0, 10, Some(b"g*"), None), (0, vec![]));
        assert_eq!(expired_keys(&store), ["gone"]);
        assert!(store.entries.borrow().contains_key("other"));
        assert_eq!(
            store.scan(0, 10, None, Some("string")),
            (0, vec!["live".to_owned()])
        );
        assert_eq!(store.scan(0, 10, None, Some("list")), (0, vec![]));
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
            let fields = vec![("field".into(), "value".to_owned())];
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
            .add_stream_entry("stream", "*", vec![("f".into(), "v".to_owned())])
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
}
