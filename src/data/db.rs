use std::{
    cell::{Cell, Ref, RefCell},
    collections::{HashMap, HashSet},
    num::NonZeroU64,
    rc::Rc,
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
        Arc,
    },
    time::SystemTime,
};

use ahash::RandomState;
use anyhow::{bail, Result};

use crate::clock::Ticks;

use super::evict::{KeyClock, Usage};
use super::lazy_free::{LazyFree, LAZYFREE_THRESHOLD};
use super::list::ListRecord;
use super::notify::{Classes, Invalidation};
use super::rdb;
use super::sorted_set::SortedSetRecord;
use super::stream::StreamRecord;

mod blocked_lists;
mod blocked_streams;
mod volatile;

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
    /// Whether `BLESS SET key NO-EVICT` protects the key from eviction, as
    /// Redis keeps the bit in each key's `kvBits`. Change it only through
    /// [`Keyspace`], which indexes the keys that have it.
    pub(super) no_evict: bool,
}

impl Clone for Entry {
    fn clone(&self) -> Self {
        Entry {
            value: self.value.clone(),
            expiry: self.expiry,
            lru: AtomicU32::new(self.lru()),
            raw: self.raw,
            no_evict: self.no_evict,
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
            no_evict: false,
        }
    }

    pub(super) fn new_stream() -> Self {
        Entry::with_expiry(Value::Stream(Arc::new(StreamRecord::new())), None)
    }

    pub(super) fn new_sorted_set() -> Self {
        Entry::with_expiry(Value::SortedSet(Arc::new(SortedSetRecord::new())), None)
    }

    pub(super) fn lru(&self) -> u32 {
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

/// `time` in Unix milliseconds. Times before 1970 become 1 ms, which has
/// already passed.
pub(super) fn unix_millis(time: SystemTime) -> NonZeroU64 {
    let millis = time
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    NonZeroU64::new(millis).unwrap_or(NonZeroU64::MIN)
}

pub(super) use super::key::Key;

/// The keys and their entries, sharded so `SCAN` can walk it in an order
/// that its growing and shrinking leave unchanged (see [`ShardMap::scan`]),
/// with the index of the keys that have an expiry.
pub(super) use volatile::Keyspace;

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
    /// What it saves of each key's eviction clock.
    pub(super) usage: Usage,
    /// Whether it compresses its strings, as Redis' `rdbcompression` was
    /// when it was taken.
    pub(super) compress: bool,
    /// Counts it among the snapshots alive, for as long as it lives.
    pub(super) _live: Live,
}

/// How many snapshots are alive, which [`snapshots_alive`] reads.
static SNAPSHOTS_ALIVE: AtomicUsize = AtomicUsize::new(0);

/// A snapshot's place in [`SNAPSHOTS_ALIVE`], given up when it drops.
pub(super) struct Live;

impl Live {
    pub(super) fn new() -> Self {
        SNAPSHOTS_ALIVE.fetch_add(1, Ordering::Relaxed);
        Live
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        SNAPSHOTS_ALIVE.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Whether any snapshot is alive, which may hold values the keyspace has
/// let go of.
#[must_use]
pub fn snapshots_alive() -> bool {
    SNAPSHOTS_ALIVE.load(Ordering::Relaxed) > 0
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
        rdb::save_dbs(&mut rdb, dbs, self.stream_db, self.usage, self.compress)?;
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
    list_waiters: RefCell<Map<Key, ListWaiters>>,
    /// Keys pushed to while a `BLPOP` waits on them, in the order they
    /// became ready, not yet served (see [`Store::serve_blocked_lists`]).
    ready_lists: RefCell<Vec<Key>>,
    /// The keys in `ready_lists`, so marking one is not a scan.
    ready_set: RefCell<HashSet<Key, RandomState>>,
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
    pub(super) changes: Cell<u64>,
    serving: Cell<bool>,
    /// The lists with elements popped for waiters not yet taken.
    in_flight: RefCell<Map<Key, InFlight>>,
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
    stream_waiters: RefCell<Map<Key, StreamWaiters>>,
    /// The ID of the next blocked `XREAD`.
    next_stream_wait: Cell<u64>,
    /// Keys a client's write signalled while an `XREAD` waits on them, in
    /// the order they were signalled, not yet served (see
    /// [`Store::serve_blocked_lists`]).
    ready_streams: RefCell<Vec<Key>>,
    /// The keys in `ready_streams`, so marking one is not a scan.
    ready_stream_set: RefCell<HashSet<Key, RandomState>>,
    /// Keys the leader's writes signalled for blocked `XREAD`s since its
    /// command began (see [`Store::end_leader_command`]).
    leader_signalled: RefCell<Vec<Key>>,
    /// The `WATCH`es of each key.
    watchers: RefCell<Map<Key, Vec<Watch>>>,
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
    pub(super) shared: Rc<Shared>,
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
    /// Keys dropped because they had expired, by a lookup or the active
    /// expire cycle, as Redis' `stat_expiredkeys`.
    pub(super) expired_keys: Cell<u64>,
    /// How keys keep the clock eviction reads (see [`KeyClock`]).
    pub(super) key_clock: KeyClock,
    /// The Unix seconds [`Shared::lru_clock`] was last cut from, for the
    /// minutes an LFU key keeps.
    pub(super) unix_secs: Cell<u64>,
    /// The keyspace notifications turned on, and where they go.
    pub(super) notifier: super::notify::Notifier,
    /// The keys a writable replica's clients gave an expiry.
    pub(super) replica_keys: super::replica_keys::ReplicaKeys,
    /// Whether snapshots and `DUMP` payloads compress their strings.
    pub(super) rdb_compression: RdbCompression,
    /// Whether an AOF replays into the databases, so a woken `XREAD`
    /// does not read them yet (see [`Databases::hold_readers`]).
    pub(super) readers_held: Cell<bool>,
}

/// Redis' `rdbcompression`: whether strings in snapshots and `DUMP`
/// payloads are LZF-compressed, on unless turned off.
pub(super) struct RdbCompression(Cell<bool>);

impl Default for RdbCompression {
    fn default() -> Self {
        Self(Cell::new(true))
    }
}

impl RdbCompression {
    pub(super) fn get(&self) -> bool {
        self.0.get()
    }

    pub(super) fn set(&self, on: bool) {
        self.0.set(on);
    }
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
    pub(super) fn replace_entries(&self, entries: HashMap<Key, Entry>) {
        let old = std::mem::replace(
            &mut *self.entries.borrow_mut(),
            entries.into_iter().collect(),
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
    /// popped elements, with the eviction clocks the loader stamped: the
    /// others did not change.
    pub(super) fn merge_entries(&self, loaded: HashMap<Key, Entry>, replace: bool) -> Result<()> {
        let mut keys = Vec::with_capacity(loaded.len());
        {
            let mut entries = self.entries.borrow_mut();
            if !replace {
                if let Some(key) = loaded
                    .keys()
                    .find(|key| entries.contains_key(key.as_bytes()))
                {
                    bail!(
                        "duplicate key '{}' in database {}",
                        String::from_utf8_lossy(key),
                        self.index
                    );
                }
            }
            let mut replaced = Vec::new();
            for (key, entry) in loaded {
                self.touch_watchers(&key, false);
                self.shared.notifier.invalidate(Invalidation::Written(&key));
                keys.push(key.clone());
                // Removed first, so the loaded key has its own NO-EVICT
                // flag.
                if let Some(old) = entries.remove(&key) {
                    replaced.push(old.value);
                }
                entries.insert(key, entry);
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
        self.track_loaded_idmp_keys();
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
        let (mut dbs, stream_db) = rdb::load_dbs(rdb, |entry, idle, freq| {
            self.stamp_loaded(entry, idle, freq);
        })?;
        self.replace_entries(dbs.remove(&0).unwrap_or_default());
        self.serve_blocked_lists();
        Ok(stream_db)
    }

    /// Signal readers blocked on keys a snapshot just loaded, as Redis'
    /// `dbAdd` signals each key it loads as ready. They are served later,
    /// by [`Store::serve_blocked_lists`], as once the command or the whole
    /// transaction that loaded it has run.
    fn signal_loaded_waiters(&self) {
        let lists: Vec<Key> = self.list_waiters.borrow().keys().cloned().collect();
        for key in lists {
            self.mark_list_ready(&key);
        }
        // Every waited key is signalled: one the snapshot did not load as a
        // stream is missing or of another type, which the woken reader
        // skips, as Redis skips a ready key of the wrong type.
        let keys: Vec<Key> = self.stream_waiters.borrow().keys().cloned().collect();
        for key in keys {
            self.notify_stream_waiters(&key);
        }
    }

    /// Signal readers blocked on `keys`, which were just loaded over the
    /// dataset, as Redis' `dbAdd` signals each key it loads as ready. They
    /// are served later, as [`Store::signal_loaded_waiters`] says.
    fn signal_waiters_on(&self, keys: &[Key]) {
        for key in keys {
            if self.list_waiters.borrow().contains_key(key.as_bytes()) {
                self.mark_list_ready(key);
            }
        }
        for key in keys {
            if self.stream_waiters.borrow().contains_key(key.as_bytes()) {
                self.notify_stream_waiters(key);
            }
        }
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
            usage: self.usage(),
            compress: self.shared.rdb_compression.get(),
            _live: Live::new(),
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
    pub fn add_watcher(&self, key: &[u8], flag: Rc<Cell<bool>>) {
        let expired = self.expire_if_needed(key) && self.entries.borrow().contains_key(key);
        self.watchers
            .borrow_mut()
            .entry(Key::from(key))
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
    pub fn watched_key_expired(&self, key: &[u8], flag: &Rc<Cell<bool>>) -> bool {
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

    pub fn remove_watcher(&self, key: &[u8], flag: &Rc<Cell<bool>>) {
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
        Self::clock_ms_at(Ticks::now())
    }

    #[must_use]
    pub fn clock_ms_at(now: Ticks) -> NonZeroU64 {
        NonZeroU64::new(now.unix_ms()).unwrap_or(NonZeroU64::MIN)
    }

    /// Record that `key` was dropped because it had expired. Its watches
    /// see it gone even if a write put a new value in its place, as Redis
    /// deletes the key before the write recreates it. An element popped
    /// from it for a waiter stays popped, even if the drop happens while
    /// serving `BLPOP`s, as Redis has propagated its `DEL`.
    pub(super) fn expired_dropped(&self, key: &[u8]) {
        self.forget_expired(key);
        self.list_pending();
        let mut lists = self.list_effects.borrow_mut();
        let at = lists.effects.len();
        lists.expired.push((at, Key::from(key)));
    }

    /// What every drop of an expired key does, whether a lookup or the
    /// active expire cycle found it: its watches see it gone, an element
    /// popped from it for a waiter stays popped, and it counts in
    /// `expired_keys`. Redis' `deleteExpiredKeyAndPropagate`, but for
    /// the `DEL`, which each caller sends its own way.
    pub(super) fn forget_expired(&self, key: &[u8]) {
        self.changes.set(self.changes.get() + 1);
        self.list_replaced(key);
        self.touch_watchers(key, true);
        self.shared.notifier.invalidate(Invalidation::Dropped(key));
        let expired = &self.shared.expired_keys;
        expired.set(expired.get() + 1);
        self.notify(Classes::EXPIRED, "expired", key);
    }

    /// Whether `key` holds an entry that has expired. Only a leader
    /// (`ExpiryMode::Drop`) removes it; a replica hides it until the
    /// leader's `DEL`.
    pub(super) fn expire_if_needed(&self, key: &[u8]) -> bool {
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
    pub(super) fn live(&self, key: &[u8]) -> Option<Ref<'_, Entry>> {
        let entry = self.live_untouched(key)?;
        self.accessed(&entry);
        Some(entry)
    }

    /// [`Store::live`] without counting an access, as Redis' lookups with
    /// `LOOKUP_NOTOUCH`, such as `TYPE`'s and `EXISTS`'s.
    pub(super) fn live_untouched(&self, key: &[u8]) -> Option<Ref<'_, Entry>> {
        let entry = Ref::filter_map(self.entries.borrow(), |entries| entries.get(key)).ok()?;
        if !self.expired(&entry) {
            return Some(entry);
        }
        drop(entry);
        self.expire_if_needed(key);
        None
    }

    /// [`Store::live`] for a read, which reports a missing key, as Redis'
    /// `lookupKeyRead` does with a `keymiss` event.
    pub(super) fn read(&self, key: &[u8]) -> Option<Ref<'_, Entry>> {
        let entry = self.live(key);
        if entry.is_none() {
            self.notify_miss(key);
        }
        entry
    }

    /// [`Store::live_untouched`] for a read, as [`Store::read`].
    pub(super) fn read_untouched(&self, key: &[u8]) -> Option<Ref<'_, Entry>> {
        let entry = self.live_untouched(key);
        if entry.is_none() {
            self.notify_miss(key);
        }
        entry
    }

    /// See [`Store::lru_clock`]: `LRU_CLOCK_MAX` in Redis.
    pub(super) const LRU_CLOCK_MAX: u32 = (1 << 24) - 1;

    /// Refresh the LRU clock from the system clock. The server does it
    /// every 100 ms, as Redis' `serverCron` does at its default `hz`.
    pub fn update_lru_clock(&self) {
        let seconds = unix_millis(SystemTime::now()).get() / 1000;
        let clock = u32::try_from(seconds & u64::from(Self::LRU_CLOCK_MAX)).unwrap_or(0);
        self.shared.unix_secs.set(seconds);
        self.shared.lru_clock.set(clock);
    }

    /// The LRU clock entries are stamped with when looked up.
    pub(super) fn lru_clock(&self) -> u32 {
        if self.shared.lru_clock.get() == 0 {
            self.update_lru_clock();
        }
        self.shared.lru_clock.get()
    }

    /// `TOUCH`: how many of `keys` exist and have not expired, counting a
    /// key once for each time it is named, as Redis does. Unlike `EXISTS`,
    /// each counts as an access for `OBJECT IDLETIME`.
    #[must_use]
    pub fn touch(&self, keys: &[&[u8]]) -> usize {
        keys.iter().filter(|key| self.read(key).is_some()).count()
    }

    /// Whether `key` exists and has not expired, looked up for a write, as
    /// Redis' `lookupKeyWrite`: a key found counts as an access, and a
    /// missing one is not reported as a `keymiss`.
    #[must_use]
    pub fn holds(&self, key: &[u8]) -> bool {
        self.live(key).is_some()
    }

    /// `EXISTS`: how many of `keys` exist and have not expired, counting a
    /// key once for each time it is named, as Redis does.
    #[must_use]
    pub fn exists(&self, keys: &[&[u8]]) -> usize {
        keys.iter()
            .filter(|key| self.read_untouched(key).is_some())
            .count()
    }

    /// `DEL`: remove `keys`, and return how many existed and had not
    /// expired.
    pub fn del(&self, keys: &[&[u8]]) -> usize {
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
                    self.notify(Classes::GENERIC, "del", key);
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
    pub fn notify_watchers(&self, key: &[u8]) {
        self.changed();
        self.modified(key);
        self.list_changed(key);
        if !self.watchers.borrow().is_empty() {
            let gone = !self.entries.borrow().contains_key(key);
            self.touch_watchers(key, gone);
        }
        self.shared.notifier.invalidate(Invalidation::Written(key));
    }

    pub(super) fn touch_watchers(&self, key: &[u8], gone: bool) {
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
        self.empty_and_free(false);
        self.shared.notifier.invalidate(Invalidation::Flushed);
    }

    /// Remove every key and free them in the background, as `FLUSHDB
    /// ASYNC` does. The keyspace is empty as soon as this returns.
    pub fn flush_async(&self) {
        self.empty_and_free(true);
        self.shared.notifier.invalidate(Invalidation::Flushed);
    }

    /// Remove every key, freeing them in the background if `lazy`, without
    /// telling the clients that cache keys, as `FLUSHALL` tells them once.
    pub(super) fn empty_and_free(&self, lazy: bool) {
        let emptied = self.empty();
        if lazy {
            self.free_entries(emptied);
        }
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
            let here = entries.contains_key(key.as_bytes());
            let incoming = replacing.get(key.as_bytes());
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
        let present = |waited: Vec<Key>| -> Vec<Key> {
            let entries = self.entries.borrow();
            waited
                .into_iter()
                .filter(|key| entries.contains_key(key.as_bytes()))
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
            if emptied.contains_key(key.as_bytes()) {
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

    #[must_use]
    pub fn type_(&self, key: &[u8]) -> String {
        let Some(entry) = self.read_untouched(key) else {
            return "none".into();
        };
        entry.value.type_name().into()
    }

    /// The expiry of `key` in Unix milliseconds, looked up as `EXPIRE`
    /// looks keys up: `None` if the key is absent or has expired, and
    /// `Some(None)` if it has no expiry.
    #[must_use]
    pub fn expiry(&self, key: &[u8]) -> Option<Option<u64>> {
        self.live(key)
            .map(|entry| entry.expiry.map(NonZeroU64::get))
    }

    /// [`Store::expiry`] as `TTL` looks keys up: not an access, as with
    /// Redis' `LOOKUP_NOTOUCH`.
    #[must_use]
    pub fn expiry_untouched(&self, key: &[u8]) -> Option<Option<u64>> {
        self.live_untouched(key)
            .map(|entry| entry.expiry.map(NonZeroU64::get))
    }

    /// Make `key` expire at `when`, in Unix milliseconds, if it holds an
    /// entry. A time at or before 1970 is kept as 1 ms, which has passed
    /// too. Watchers count the key as modified, even if the expiry is the
    /// same, as in Redis.
    pub fn expire_at(&self, key: &[u8], when: i64) {
        let when = u64::try_from(when)
            .ok()
            .and_then(NonZeroU64::new)
            .unwrap_or(NonZeroU64::MIN);
        let set = {
            let mut entries = self.entries.borrow_mut();
            let set = match entries.get_mut(key) {
                Some(entry) => {
                    entry.expiry = Some(when);
                    true
                }
                None => false,
            };
            if set {
                entries.note_expiry(key);
            }
            set
        };
        if set {
            self.expiry_given(key);
            self.notify_watchers(key);
            self.notify(Classes::GENERIC, "expire", key);
            self.dirtied(1);
        }
    }

    /// `PERSIST`: remove the expiry of `key`, if it is live and has one.
    /// Returns whether it did.
    pub fn persist(&self, key: &[u8]) -> bool {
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
            self.notify(Classes::GENERIC, "persist", key);
            self.dirtied(1);
        }
        removed
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::{future::Future, pin::Pin};

    use tokio::time::{Duration, Instant};

    use super::blocked_lists::Popped;
    use super::*;
    use crate::data::list;
    use crate::data::stream::{StreamValue, XReadLimits};
    use crate::types::{RedisError, XReadBlockType};

    /// The expired keys [`Store::take_list_effects`] returns, without
    /// their places.
    pub(in crate::data) fn expired_keys(store: &Store) -> Vec<Key> {
        let expired = store.take_list_effects().expired;
        expired.into_iter().map(|(_, key)| key).collect()
    }

    #[test]
    fn writes_treat_expired_keys_as_missing() {
        let store = Store::default();
        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        store.set(b"k", Arc::from(&b"v"[..]), past);
        assert_eq!(store.rpush(b"k", &["a"]).unwrap(), 1);
        assert_eq!(store.type_(b"k"), "list");

        store.set(b"k", Arc::from(&b"v"[..]), past);
        assert_eq!(
            list::strings(store.lpop(b"k", 1).unwrap()),
            Vec::<String>::new()
        );
    }

    #[test]
    fn exists_and_xlen_treat_an_expired_stream_as_missing() {
        let store = Store::default();
        store.add_stream_entry(b"s", "1-0", vec![]).unwrap();
        store.set(b"a", Arc::from(&b"v"[..]), None);
        assert_eq!(store.xlen(b"s").unwrap(), 1);
        assert_eq!(store.exists(&[b"s", b"s", b"a", b"missing"]), 3);

        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        store.entries.borrow_mut().get_mut(b"s").unwrap().expiry =
            Entry::new(Value::List(Arc::default()), past).expiry;
        assert_eq!(store.exists(&[b"s", b"a"]), 1);
        assert_eq!(store.xlen(b"s").unwrap(), 0);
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
            store.set(key.as_bytes(), Arc::from(&b"v"[..]), None);
        }
        let (popped, failed, read) = (watch(b"popped"), watch(b"failed"), watch(b"read"));
        for key in ["popped", "failed", "read"] {
            store
                .entries
                .borrow_mut()
                .get_mut(key.as_bytes())
                .unwrap()
                .expiry = Entry::new(Value::List(Arc::default()), past).expiry;
        }

        assert_eq!(
            list::strings(store.lpop(b"popped", 1).unwrap()),
            Vec::<String>::new()
        );
        assert!(popped.get());
        assert!(store.add_stream_entry(b"failed", "0-0", vec![]).is_err());
        assert!(failed.get());
        assert!(store.with_string(b"read", |v| v.is_none()).unwrap());
        assert!(read.get());

        let missing = watch(b"missing");
        assert_eq!(
            list::strings(store.lpop(b"missing", 1).unwrap()),
            Vec::<String>::new()
        );
        assert!(!missing.get());

        // A key that had expired before the watch changes nothing when dropped.
        store.set(b"stale", Arc::from(&b"v"[..]), past);
        let stale = watch(b"stale");
        assert!(store.with_string(b"stale", |v| v.is_none()).unwrap());
        assert!(!stale.get());
    }

    /// The key and value of a pop.
    pub(super) fn pair(popped: Option<Popped>) -> Option<(String, String)> {
        popped.map(|popped| {
            (
                String::from_utf8(popped.key.into()).unwrap(),
                String::from_utf8(popped.value.to_vec()).unwrap(),
            )
        })
    }

    /// A `BLPOP` on `keys` that waits forever, polled until it blocks, so
    /// the test decides when it is dropped.
    pub(in crate::data) async fn pending_pop<'a>(
        store: &'a Store,
        keys: &'a [&'a [u8]],
    ) -> Pin<Box<impl Future<Output = Result<Option<Popped>>> + 'a>> {
        let mut pop = Box::pin(store.blpop(keys, 0.0, || Ok(()), Box::new(|| false)));
        assert!(futures::poll!(pop.as_mut()).is_pending());
        pop
    }

    #[test]
    fn emptying_a_list_or_sorted_set_deletes_the_key() {
        let store = Store::default();
        store.rpush(b"l", &["a", "b"]).unwrap();
        assert_eq!(list::strings(store.lpop(b"l", 1).unwrap()), ["a"]);
        assert_eq!(store.type_(b"l"), "list");
        let watched = Rc::new(Cell::new(false));
        store.add_watcher(b"l", Rc::clone(&watched));
        assert_eq!(list::strings(store.lpop(b"l", 5).unwrap()), ["b"]);
        assert_eq!(store.type_(b"l"), "none");
        assert!(watched.get());

        store.rpush(b"b", &["v"]).unwrap();
        let popped =
            futures::executor::block_on(store.blpop(&[b"b"], 0.0, || Ok(()), Box::new(|| false)))
                .unwrap();
        let popped = pair(popped);
        assert_eq!(popped, Some(("b".to_owned(), "v".to_owned())));
        assert_eq!(store.type_(b"b"), "none");

        // Deleting an already-empty list notifies watchers, too.
        store.rpush(b"e", &[] as &[&[u8]]).unwrap();
        let empty = Rc::new(Cell::new(false));
        store.add_watcher(b"e", Rc::clone(&empty));
        assert_eq!(
            list::strings(store.lpop(b"e", 0).unwrap()),
            Vec::<String>::new()
        );
        assert_eq!(store.type_(b"e"), "none");
        assert!(empty.get());

        store.zadd(b"z", &[(1.0, &b"m"[..])]).unwrap();
        assert_eq!(store.zrem(b"z", &[&b"other"[..]]).unwrap(), 0);
        assert_eq!(store.type_(b"z"), "zset");
        assert_eq!(store.zrem(b"z", &[&b"m"[..]]).unwrap(), 1);
        assert_eq!(store.type_(b"z"), "none");
        assert_eq!(store.db_size(), 0);
    }

    /// The entry IDs `XREAD` returned for the first occurrence of `key`.
    pub(super) fn entry_ids(read: &[(&[u8], StreamValue)], key: &[u8]) -> Vec<String> {
        let (_, entries) = read.iter().find(|(k, _)| *k == key).expect("key in reply");
        entries.iter().map(|(id, _)| id.to_string()).collect()
    }

    /// Block an `XREAD` on `key` from `start`, then run `write`; return the
    /// IDs it read, or `None` if it is still blocked.
    pub(in crate::data) async fn read_after(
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
                        &[(key.as_bytes(), start)],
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
        Some(entry_ids(&read, key.as_bytes()))
    }

    #[tokio::test]
    async fn loading_a_snapshot_serves_blocked_readers() {
        let leader = Store::default();
        for id in ["1-1", "2-1"] {
            leader
                .add_stream_entry(b"s", id, vec![(b"f"[..].into(), b"v"[..].into())])
                .unwrap();
        }
        leader
            .add_stream_entry(b"t", "1-1", vec![(b"f"[..].into(), b"v"[..].into())])
            .unwrap();
        leader.rpush(b"l", &["a"]).unwrap();
        leader.set(b"str", Arc::from(&b"v"[..]), None);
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
                                &[(b"str", "0"), (b"t", "0")],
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
                                .blpop(&[b"l"], 0.0, || Ok(()), Box::new(|| false))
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
                                &[(b"s", "0"), (b"t", "0")],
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
                assert_eq!(ids(b"s"), ["1-1", "2-1"]);
                assert_eq!(ids(b"t"), ["1-1"]);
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
        store.zadd(b"z", &[(1.0, &b"m"[..])]).unwrap();
        store.entries.borrow_mut().get_mut(b"z").unwrap().expiry =
            Entry::new(Value::List(Arc::default()), past).expiry;

        store.set_expiry_mode(ExpiryMode::Hide);
        assert_eq!(store.zrem(b"z", &[&b"m"[..]]).unwrap(), 0);
        store.set_expiry_mode(ExpiryMode::Ignore);
        assert_eq!(store.zcard(b"z").unwrap(), 1);
    }

    #[test]
    fn expiry_modes_follow_redis() {
        let store = Store::default();
        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        let read = |store: &Store| store.with_string(b"k", |v| v.is_some()).unwrap();

        // A replica hides an expired key from clients but keeps it.
        store.set(b"k", Arc::from(&b"10"[..]), past);
        store.set_expiry_mode(ExpiryMode::Hide);
        assert!(!read(&store));
        assert_eq!(store.db_size(), 1);
        assert_eq!(store.keys(b"*"), Vec::<String>::new());
        assert_eq!(store.type_(b"k"), "none");
        assert_eq!(store.db_size(), 1);

        // The leader's next write finds it, as the leader did.
        store.set_expiry_mode(ExpiryMode::Ignore);
        assert_eq!(store.incr_by(b"k", 1).unwrap(), 11);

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
        assert_eq!(
            list::strings(store.lrange(b"l", 0, -1).unwrap()),
            Vec::<String>::new()
        );
        assert_eq!(store.llen(b"l").unwrap(), 0);
        assert_eq!(store.db_size(), 1);

        store.set_expiry_mode(ExpiryMode::Drop);
        assert_eq!(store.llen(b"l").unwrap(), 0);
        assert_eq!(store.db_size(), 0);
        assert_eq!(expired_keys(&store), ["l"]);
    }

    fn big_list() -> Value {
        Value::List(Arc::new(
            (0..=LAZYFREE_THRESHOLD).map(|i| i.to_string()).collect(),
        ))
    }

    fn insert(store: &Store, key: &[u8], value: Value, expiry: Option<NonZeroU64>) {
        store
            .entries
            .borrow_mut()
            .insert(Key::from(key), Entry::with_expiry(value, expiry));
    }

    #[test]
    fn overwriting_or_deleting_a_large_value_frees_it_in_the_background() {
        let store = Store::default();
        insert(&store, b"k", big_list(), None);
        store.set(b"k", Arc::from(&b"v"[..]), None);
        assert!(store.shared.lazy_free.is_started());

        let store = Store::default();
        insert(&store, b"k", big_list(), None);
        assert_eq!(store.del(&[b"k"]), 1);
        assert!(store.shared.lazy_free.is_started());
    }

    #[test]
    fn small_values_are_freed_inline() {
        let store = Store::default();
        let small = Value::List(Arc::new(
            (0..LAZYFREE_THRESHOLD).map(|i| i.to_string()).collect(),
        ));
        insert(&store, b"k", small, None);
        store.set(b"k", Arc::from(&b"v"[..]), None);
        store.set(b"k", Arc::from(&b"w"[..]), None);
        assert_eq!(store.del(&[b"k"]), 1);
        assert!(!store.shared.lazy_free.is_started());
    }

    #[test]
    fn expired_large_values_are_freed_in_the_background() {
        let expired = Some(NonZeroU64::MIN);
        // Each way an expired key leaves the keyspace on access.
        let paths: [fn(&Store); 4] = [
            |store| assert!(store.with_string(b"k", |rec| rec.is_none()).unwrap()),
            |store| assert_eq!(store.keys(b"*"), Vec::<String>::new()),
            |store| {
                assert_eq!(
                    list::strings(store.lpop(b"k", 1).unwrap()),
                    Vec::<String>::new(),
                );
            },
            |store| {
                store
                    .add_stream_entry(b"k", "*", vec![(b"f"[..].into(), b"v"[..].into())])
                    .unwrap();
            },
        ];
        for path in paths {
            let store = Store::default();
            insert(&store, b"k", big_list(), expired);
            path(&store);
            assert!(store.shared.lazy_free.is_started());
            assert_eq!(expired_keys(&store), ["k"]);
        }
    }

    #[test]
    fn a_replica_keeps_expired_values_until_the_leader_deletes_them() {
        let store = Store::default();
        store.set_expiry_mode(ExpiryMode::Hide);
        insert(&store, b"k", big_list(), Some(NonZeroU64::MIN));
        assert_eq!(
            list::strings(store.lpop(b"k", 1).unwrap()),
            Vec::<String>::new()
        );
        assert_eq!(store.db_size(), 1);
        assert!(!store.shared.lazy_free.is_started());
    }

    #[test]
    fn flushall_async_hands_off_a_large_keyspace() {
        let store = Store::default();
        for i in 0..=LAZYFREE_THRESHOLD {
            store.set(i.to_string().as_bytes(), Arc::from(&b"v"[..]), None);
        }
        let flag = Rc::new(Cell::new(false));
        store.add_watcher(b"0", flag.clone());
        store.flush_async();
        assert_eq!(store.db_size(), 0);
        assert!(flag.get());
        assert!(store.shared.lazy_free.is_started());
    }

    #[test]
    fn flushall_async_frees_a_small_keyspace_inline() {
        let store = Store::default();
        store.set(b"k", Arc::from(&b"v"[..]), None);
        store.flush_async();
        assert_eq!(store.db_size(), 0);
        assert!(!store.shared.lazy_free.is_started());
    }

    #[test]
    fn flushall_sync_frees_inline() {
        let store = Store::default();
        insert(&store, b"k", big_list(), None);
        store.flush();
        assert_eq!(store.db_size(), 0);
        assert!(!store.shared.lazy_free.is_started());
    }

    /// Every value as a comparable string, by key.
    fn dump(entries: &HashMap<Key, Entry>) -> Vec<(Key, String)> {
        let mut out: Vec<_> = entries
            .iter()
            .map(|(key, entry)| {
                let value = match &entry.value {
                    Value::String(s) => String::from_utf8_lossy(s).into_owned(),
                    Value::List(list) => format!("{list:?}"),
                    Value::SortedSet(set) => format!("{:?}", set.entries().collect::<Vec<_>>()),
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
        store.set(b"s", Arc::from(&b"1"[..]), None);
        store.rpush(b"l", &["a", "b"]).unwrap();
        store
            .zadd(b"z", &[(1.0, &b"m"[..]), (2.0, &b"n"[..])])
            .unwrap();
        store
            .add_stream_entry(b"x", "1-1", vec![(b"f"[..].into(), b"v"[..].into())])
            .unwrap();
        store.set(b"gone", Arc::from(&b"v"[..]), None);
        let before = dump(
            &rdb::load(&store.snapshot().into_rdb(&AtomicBool::new(false)).unwrap()[..]).unwrap(),
        );

        let snapshot = store.snapshot();
        store.incr_by(b"s", 1).unwrap();
        store.rpush(b"l", &["c"]).unwrap();
        store.lpop(b"l", 1).unwrap();
        store.zadd(b"z", &[(3.0, &b"m"[..])]).unwrap();
        store.zrem(b"z", &[&b"n"[..]]).unwrap();
        store
            .add_stream_entry(b"x", "2-1", vec![(b"f"[..].into(), b"w"[..].into())])
            .unwrap();
        store.del(&[b"gone"]);
        store.set(b"new", Arc::from(&b"v"[..]), None);
        let taken =
            dump(&rdb::load(&snapshot.into_rdb(&AtomicBool::new(false)).unwrap()[..]).unwrap());
        assert_eq!(taken, before);

        // The store itself has every write.
        assert_eq!(
            list::strings(store.lrange(b"l", 0, -1).unwrap()),
            ["b", "c"]
        );
        assert_eq!(
            store.zrange(b"z", 0, -1).unwrap(),
            [(Arc::from(&b"m"[..]), 3.0)]
        );
        assert!(store.with_string(b"s", |v| **v.unwrap() == *b"2").unwrap());
        assert_eq!(store.db_size(), 5);
    }

    #[test]
    fn a_snapshot_shares_values_instead_of_copying_them() {
        let store = Store::default();
        insert(&store, b"l", big_list(), None);
        let snapshot = store.snapshot();
        let entries = store.entries.borrow();
        let (Value::List(stored), Value::List(taken)) =
            (&entries[b"l"].value, &snapshot.dbs[0].1[0].1.value)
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
        store.rpush(b"l", &refs).unwrap();
        let snapshot = store.snapshot();
        store.rpush(b"l", &["back"]).unwrap();
        store.lpush(b"l", &["front"]).unwrap();
        assert_eq!(list::strings(store.lpop(b"l", 2).unwrap()), ["front", "0"]);
        let entries = store.entries.borrow();
        let (Value::List(stored), Value::List(taken)) =
            (&entries[b"l"].value, &snapshot.dbs[0].1[0].1.value)
        else {
            panic!("l is not a list")
        };
        // At most the first and last chunks differ from the snapshot's.
        assert!(stored.chunks_not_shared_with(taken) <= 2);
        assert!(taken.chunks_not_shared_with(stored) <= 2);
        assert_eq!(taken.len(), 10_000);
        assert!(taken.iter().eq(items.iter().map(String::as_bytes)));
    }

    #[test]
    fn a_write_to_a_shared_set_leaves_the_snapshot_as_it_was() {
        let store = Store::default();
        let members: Vec<String> = (0..10_000).map(|i| format!("m{i}")).collect();
        let scored: Vec<(f64, &[u8])> = (0..)
            .map(f64::from)
            .zip(members.iter().map(String::as_bytes))
            .collect();
        store.zadd(b"z", &scored).unwrap();
        let snapshot = store.snapshot();
        store
            .zadd(b"z", &[(-1.0, &b"m5000"[..]), (0.5, &b"new"[..])])
            .unwrap();
        store.zrem(b"z", &[&b"m0"[..]]).unwrap();
        assert_eq!(
            store.zrange(b"z", 0, 2).unwrap(),
            [
                (Arc::from(&b"m5000"[..]), -1.0),
                (Arc::from(&b"new"[..]), 0.5),
                (Arc::from(&b"m1"[..]), 1.0),
            ]
        );
        let entries = store.entries.borrow();
        let Value::SortedSet(taken) = &snapshot.dbs[0].1[0].1.value else {
            panic!("z is not a sorted set")
        };
        assert_eq!(taken.len(), 10_000);
        assert_eq!(taken.rank(b"m5000"), Some(5000));
        assert_eq!(taken.score(b"new"), None);
        assert!(taken
            .entries()
            .map(|(m, _)| m)
            .eq(members.iter().map(String::as_bytes)));
        assert!(matches!(&entries[b"z"].value, Value::SortedSet(s) if s.len() == 10_000));
    }

    #[test]
    fn removing_nothing_does_not_copy_a_shared_set() {
        let store = Store::default();
        store.zadd(b"z", &[(1.0, &b"m"[..])]).unwrap();
        let snapshot = store.snapshot();
        assert_eq!(store.zrem(b"z", &[&b"absent"[..]]).unwrap(), 0);
        let entries = store.entries.borrow();
        let (Value::SortedSet(stored), Value::SortedSet(taken)) =
            (&entries[b"z"].value, &snapshot.dbs[0].1[0].1.value)
        else {
            panic!("z is not a sorted set")
        };
        assert!(Arc::ptr_eq(stored, taken));
    }

    #[test]
    fn a_cancelled_snapshot_stops() {
        let store = Store::default();
        store.set(b"k", Arc::from(&b"v"[..]), None);
        assert!(store.snapshot().into_rdb(&AtomicBool::new(true)).is_err());
    }

    #[test]
    fn a_snapshot_can_move_to_another_thread() {
        fn assert_send<T: Send + 'static>() {}
        assert_send::<Snapshot>();
    }

    pub(in crate::data) fn expiry_of(store: &Store, key: &[u8]) -> Option<NonZeroU64> {
        store.entries.borrow()[key].expiry
    }

    #[test]
    fn idletime_counts_from_the_last_lookup_and_allows_for_the_clock_wrapping() {
        let store = Store::default();
        // A clock well clear of wrapping, which is checked on its own.
        store.shared.lru_clock.set(100);
        store.set(b"k", Arc::from(&b"v"[..]), None);
        let now = store.lru_clock();
        store.entries.borrow()[b"k"].touch(now.wrapping_sub(5) & Store::LRU_CLOCK_MAX);
        assert_eq!(store.object_idletime(b"k"), Some(5));
        // Neither `TYPE` nor `OBJECT` counts as an access, a read does.
        assert_eq!(store.type_(b"k"), "string");
        assert_eq!(store.object_encoding(b"k"), Some("embstr"));
        assert_eq!(store.exists(&[b"k"]), 1);
        assert_eq!(store.expiry_untouched(b"k"), Some(None));
        assert_eq!(store.object_idletime(b"k"), Some(5));
        assert!(store.with_string(b"k", |v| v.is_some()).unwrap());
        assert_eq!(store.object_idletime(b"k"), Some(0));
        // `TOUCH`, `EXPIRE` and `PERSIST` look keys up as accesses, the
        // last even with no expiry to remove.
        let accesses: [&dyn Fn(&Store); 3] = [
            &|store| assert_eq!(store.touch(&[b"k"]), 1),
            &|store| assert_eq!(store.expiry(b"k"), Some(None)),
            &|store| assert!(!store.persist(b"k")),
        ];
        for access in accesses {
            store.entries.borrow()[b"k"].touch(now.wrapping_sub(5) & Store::LRU_CLOCK_MAX);
            access(&store);
            assert_eq!(store.object_idletime(b"k"), Some(0));
        }
        // A key last seen just before the clock wrapped.
        store.shared.lru_clock.set(3);
        store.entries.borrow()[b"k"].touch(Store::LRU_CLOCK_MAX - 1);
        assert_eq!(store.object_idletime(b"k"), Some(4));
        assert_eq!(store.object_idletime(b"missing"), None);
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
            store.set(format!("key:{i}").as_bytes(), Arc::clone(&value), None);
        }
        let items: Vec<String> = (0..1_000_000).map(|i| format!("item{i}")).collect();
        let refs: Vec<&str> = items.iter().map(String::as_str).collect();
        store.rpush(b"list", &refs).unwrap();
        let members: Vec<(f64, &[u8])> = (0..)
            .map(f64::from)
            .zip(refs.iter().map(|r| r.as_bytes()))
            .collect();
        store.zadd(b"zset", &members).unwrap();
        for i in 1..=1_000_000 {
            let fields = vec![(b"field"[..].into(), b"value"[..].into())];
            store
                .add_stream_entry(b"stream", &format!("{i}-1"), fields)
                .unwrap();
        }

        let start = Instant::now();
        let snapshot = store.snapshot();
        eprintln!("snapshot, on the command thread: {:?}", start.elapsed());
        let start = Instant::now();
        store.rpush(b"list", &["x"]).unwrap();
        eprintln!("first write to a shared list: {:?}", start.elapsed());
        let start = Instant::now();
        store.zadd(b"zset", &[(0.5, &b"x"[..])]).unwrap();
        eprintln!("first write to a shared sorted set: {:?}", start.elapsed());
        let start = Instant::now();
        store
            .add_stream_entry(b"stream", "*", vec![(b"f"[..].into(), b"v"[..].into())])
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
