use std::{
    borrow::ToOwned,
    cell::{Cell, Ref, RefCell},
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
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
use tokio::{
    sync::mpsc,
    time::{self, Duration, Instant},
};

use crate::geo::{decode, get_distance};
use crate::pattern::string_match;
use crate::types::{RedisError, XReadBlockType};

use super::dataset_digest::{self, Sha};
use super::lazy_free::{LazyFree, LAZYFREE_THRESHOLD};
use super::list::{as_integer, ListRecord, QuicklistStats};
use super::rdb;
use super::shard_map::ShardMap;
use super::sorted_set::{NanScore, SortedSetRecord, ZAddOnly, ZAddOutcome, ZAddRules, ZAdded};
use super::stream::{
    until_nul, StreamEntryId, StreamFields, StreamRecord, StreamValue, Trim, Trimmed, XAddId,
    XReadBudget, XReadLimits,
};

/// What an `XADD` did.
#[derive(Debug)]
pub enum XAdded {
    /// Appended the entry with this ID, and then trimmed this much.
    New {
        id: StreamEntryId,
        trimmed: Option<Trimmed>,
    },
    /// Found the IID already added, by this entry, so appended nothing.
    Duplicate(StreamEntryId),
}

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

/// The most bytes Redis' `int` encoding holds: no longer string spells an
/// `i64`.
const INT_ENCODING_MAX: usize = 20;

/// The most bytes Redis' `embstr` encoding holds (`OBJ_ENCODING_EMBSTR_SIZE_LIMIT`).
const EMBSTR_MAX: usize = 44;

/// What Redis' `kvobjSet` counts to embed a string with its key: the
/// object header, the key's and the value's string headers and NULs, which
/// must fit in a cache line with the key and value bytes.
const EMBSTR_OVERHEAD: usize = 16 + 1 + 2 + 4;

impl Entry {
    /// Redis' encoding of the string at `key`: `int` if it spells an
    /// integer, else `embstr` if it fits one cache line with its key, as
    /// Redis' `tryObjectEncoding` and `kvobjSet` decide, else `raw`. A
    /// string Redis made `raw` stays so (see [`Entry::raw`]).
    pub(super) fn string_encoding(&self, key: &str) -> &'static str {
        let Value::String(value) = &self.value else {
            return "";
        };
        if self.raw {
            "raw"
        } else if value.len() <= INT_ENCODING_MAX && as_integer(value).is_some() {
            "int"
        } else if value.len() <= EMBSTR_MAX && EMBSTR_OVERHEAD + key.len() + value.len() <= 64 {
            "embstr"
        } else {
            "raw"
        }
    }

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
/// Wakes a blocked `XREAD`, which then reads the store again. A wake-up
/// carries no entry, since the stream may change before the reader runs.
type StreamSender = mpsc::Sender<()>;
/// Blocked `BLPOP`s on one key, by the ID of each, oldest first.
type ListWaiters = VecDeque<Rc<ListWaiter>>;

/// One key's blocked `XREAD`s, by the ID of each read, so a read that ends
/// removes its own without scanning the others. IDs increase, so the map
/// keeps the order the reads blocked in. With each sender is the signal
/// set when the key gets an entry or a snapshot loads, so the reader
/// knows which keys woke it.
type StreamWaiters = BTreeMap<u64, (Rc<Cell<StreamSignal>>, StreamSender, Rc<StreamServe>)>;

/// One blocked `XREAD`'s read, which [`Store::serve_blocked_lists`] runs
/// for it right after a command signals one of its keys, as Redis serves
/// it then, and what that read gave it, for the reader to take when it
/// runs.
struct StreamServe {
    /// Each key read, in argument order, with the ID read after.
    starts: Vec<(String, StreamEntryId)>,
    limits: XReadLimits,
    /// The entries, or the error, the read gave once it was served.
    served: RefCell<Option<StreamServed>>,
}

/// What a served `XREAD` read: entries by key, or the error it failed with.
type StreamServed = Result<Vec<(String, StreamValue)>>;

/// How a key a blocked `XREAD` waits on was signalled since the reader
/// last ran, and so how it is checked for a stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct StreamSignal {
    /// A client signalled the key, so it is looked up as clients see it
    /// when the reader runs.
    client: bool,
    /// The leader's writes (`ExpiryMode::Ignore`) signalled the key, and
    /// the command has not ended yet (see [`Store::end_leader_command`]).
    /// Loading the AOF writes in that mode too, but only at startup, when
    /// no reader waits.
    leader_pending: bool,
    /// The key held a stream when a leader's command that signalled it
    /// ended. As Redis looks the key up then as the leader's client, where
    /// keys never expire, a stream that expired here but whose `DEL` has
    /// not arrived counts.
    leader_woke: bool,
}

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

/// A change to a list made for a blocked `BLPOP`, which the caller
/// propagates (see [`Store::take_list_effects`]).
#[derive(Debug, PartialEq, Eq)]
pub enum ListEffect {
    /// An element popped from the head of `key` for a blocked `BLPOP`: an
    /// `LPOP key`.
    Popped(String),
    /// Elements popped for blocked `BLPOP`s that ended before taking
    /// them, put back at the head of `key`: the first `replaced` elements
    /// of the list are replaced by `head`, which holds them and the
    /// elements put back among them, so the list keeps the order the
    /// elements were popped in. Elements put back one after another, with
    /// nothing else in between, join one such change, so each is sent once.
    /// With none replaced, an `LPUSH key` of `head`, last first; otherwise
    /// an `LPOP key replaced`, then that `LPUSH`, inside `MULTI` and `EXEC`.
    /// A list the pop emptied and that this change creates again gets back
    /// its `expiry`, if it had one: a `PEXPIREAT` after the `LPUSH`, inside
    /// `MULTI` and `EXEC`.
    Returned {
        key: String,
        replaced: usize,
        head: VecDeque<String>,
        expiry: Option<NonZeroU64>,
    },
}

/// The list changes taken by [`Store::take_list_effects`], in order.
#[derive(Default)]
pub struct ListEffects {
    pub effects: Vec<ListEffect>,
    /// The keys dropped on access because they had expired. As in Redis, a
    /// leader propagates a `DEL` for each, so that a replica or a replayed
    /// AOF, whose clock differs, drops them too. Each comes with the number
    /// of `effects` recorded before it, so the caller sends each `DEL` in
    /// its place: a list an element went back to may expire before the
    /// change is sent.
    pub expired: Vec<(usize, String)>,
    /// The waiters the pops among them were made for, each with the index
    /// of its pop in `effects`.
    served: Vec<(usize, Rc<ListWaiter>)>,
}

impl ListEffects {
    /// Whether there is nothing to propagate.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.effects.is_empty() && self.expired.is_empty()
    }
    /// Tell each waiter served by these changes the replication offset at
    /// the end of its pop, given the end of each effect by its index, for
    /// its client's `WAIT`.
    pub fn sent_at(&self, end: impl Fn(usize) -> usize) {
        for (index, waiter) in &self.served {
            waiter.sent.set(Some(end(*index)));
        }
    }

    /// Tell each waiter served by these changes the AOF mark that covers
    /// its pop, which its reply must wait for.
    pub fn logged_at(&self, mark: u64) {
        for (_, waiter) in &self.served {
            waiter.logged.set(Some(mark));
        }
    }
}

/// An element `BLPOP` popped.
#[derive(Debug, PartialEq, Eq)]
pub struct Popped {
    pub key: String,
    pub value: String,
    /// Whether it was popped for the call while blocked, and recorded for
    /// [`Store::take_list_effects`], rather than found at once.
    pub served: bool,
    /// For a served element, the replication offset at the end of its
    /// pop, once known (see [`ListEffects::sent_at`]).
    pub sent: Option<usize>,
    /// For a served element, the AOF mark that covers its pop, once known
    /// (see [`ListEffects::logged_at`]).
    pub logged: Option<u64>,
}

/// The client of a blocked `BLPOP`, as its waiter sees it.
pub trait BlockedClient {
    /// Whether the client is already known to be gone, or is otherwise
    /// not to be served.
    fn gone(&self) -> bool;

    /// The waiter has been handed an element.
    fn served(&self) {}
}

impl<F: Fn() -> bool> BlockedClient for F {
    fn gone(&self) -> bool {
        self()
    }
}

/// One blocked `BLPOP`, queued on every key it waits on. An element popped
/// for it is sent with its key, after which it is in no queue.
struct ListWaiter {
    id: u64,
    keys: Vec<String>,
    /// When it times out: past it, the waiter is not served.
    deadline: Option<Instant>,
    /// Its client: one known to be gone is not served, as Redis never
    /// serves a client it has freed.
    client: Box<dyn BlockedClient>,
    tx: mpsc::Sender<(String, String)>,
    /// Where the pop made for it ends (see [`Popped::sent`]).
    sent: Cell<Option<usize>>,
    /// The AOF mark that covers that pop (see [`Popped::logged`]).
    logged: Cell<Option<u64>>,
    /// Set once it is served.
    served_at: Cell<Option<Served>>,
}

/// How a waiter was served, for putting its element back if it ends
/// before taking it.
struct Served {
    /// The key popped for it.
    key: String,
    /// That key's expiry, for the list if the pop emptied it.
    expiry: Option<NonZeroU64>,
    /// The store's [`Store::changes`] count at the end of the serve.
    changes: u64,
    /// Where its element stands in the order of the pops from its key
    /// (see [`Store::returned`]).
    pop: u64,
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

/// A list with elements popped for `BLPOP`s whose waiters have not yet
/// taken them, any of which may yet go back.
#[derive(Default)]
struct InFlight {
    /// How many such elements.
    held: usize,
    /// The [`Store::changes`] count at the list's last change since the
    /// first of them was popped: an element popped before it stays popped.
    changed_at: u64,
    /// Where the elements put back at its head stand in the order of the
    /// pops from it, ascending, so the next one put back goes in its place
    /// among them. Any change to the list outside serving, or its drop on
    /// expiry, ends the run.
    runs: VecDeque<u64>,
}

/// The registration of one blocked `BLPOP`, removed when it ends.
struct ListWait<'a> {
    store: &'a Store,
    waiter: Rc<ListWaiter>,
    rx: mpsc::Receiver<(String, String)>,
}

impl<'a> ListWait<'a> {
    /// Queue a new waiter at the back of every key in `keys`.
    fn register(
        store: &'a Store,
        keys: &[&str],
        deadline: Option<Instant>,
        client: Box<dyn BlockedClient>,
    ) -> Self {
        let id = store.next_list_wait.get();
        store.next_list_wait.set(id + 1);
        let (tx, rx) = mpsc::channel(1);
        let waiter = Rc::new(ListWaiter {
            id,
            keys: keys.iter().map(|&key| key.to_owned()).collect(),
            deadline,
            client,
            tx,
            sent: Cell::new(None),
            logged: Cell::new(None),
            served_at: Cell::new(None),
        });
        let mut waiters = store.list_waiters.borrow_mut();
        for &key in keys {
            waiters
                .entry(key.to_owned())
                .or_default()
                .push_back(Rc::clone(&waiter));
        }
        drop(waiters);
        Self { store, waiter, rx }
    }
}

impl Drop for ListWait<'_> {
    fn drop(&mut self) {
        self.store.remove_list_waiter(&self.waiter);
        let Some(served) = self.waiter.served_at.take() else {
            return;
        };
        // Cancelled with an element popped for it, before taking it: the
        // element goes back to the head of its list for the next waiter,
        // as Redis never pops for a client that is gone. The changes wait
        // in the store until the caller next propagates. If its list
        // changed since, by a write, a `DEL` or a `FLUSHALL`, the pop stays
        // final, as in Redis, where the client was served at once: putting
        // the element back could revive a list cleared after it.
        if let Ok((_, value)) = self.rx.try_recv() {
            self.store.return_list_element(value, &served);
        }
        self.store.release_in_flight(&served.key);
    }
}

/// What a blocked `XREAD` waits for, so [`Store::stream_read_ready`] can
/// tell whether its read, run again now, would serve it.
pub struct StreamReady {
    /// Each key waited on, once, with the signal set when it gets an entry.
    signals: Vec<(String, Rc<Cell<StreamSignal>>)>,
    serve: Rc<StreamServe>,
}

/// The waiters one blocked `XREAD` registered, removed when it ends.
struct StreamWait<'a> {
    store: &'a Store,
    /// Each key waited on, once, with the signal set when it gets an entry.
    keys: Vec<(String, Rc<Cell<StreamSignal>>)>,
    serve: Rc<StreamServe>,
    id: u64,
}

impl<'a> StreamWait<'a> {
    /// Registers a wait on each of `keys`, which holds no key twice.
    fn register(
        store: &'a Store,
        keys: &[&str],
        tx: &StreamSender,
        serve: Rc<StreamServe>,
    ) -> Self {
        let id = store.next_stream_wait.get();
        store.next_stream_wait.set(id + 1);
        let mut waiters = store.stream_waiters.borrow_mut();
        let keys = keys
            .iter()
            .map(|&key| {
                let ready = Rc::new(Cell::default());
                waiters
                    .entry(key.to_owned())
                    .or_default()
                    .insert(id, (Rc::clone(&ready), tx.clone(), Rc::clone(&serve)));
                (key.to_owned(), ready)
            })
            .collect();
        Self {
            store,
            keys,
            serve,
            id,
        }
    }

    /// What the read gave when it was served, if it was, taken once.
    fn take_served(&self) -> Option<StreamServed> {
        self.serve.served.borrow_mut().take()
    }

    /// Whether a key signalled since the last call still holds a stream,
    /// so the read is to run again. As in Redis'
    /// `handleClientsBlockedOnKey`, a key that holds another type, or is
    /// missing, by the time the reader runs does not serve it. A key the
    /// leader signalled was looked up as the leader's client when its
    /// command ended, so a stream that expired here but whose `DEL` has
    /// not arrived still serves it: the read runs again, which hides that
    /// stream but can fail on another key of another type. Clears every
    /// signal.
    fn woken_by_stream(&self) -> bool {
        let mut woken = false;
        for (key, ready) in &self.keys {
            let signal = ready.take();
            // A leader's command still running is not expected here, as
            // the follower ends each before it yields, but is checked as
            // the leader would see the key now.
            let holds_stream = signal.leader_woke
                || (signal.leader_pending && self.store.holds_stream(key))
                || (signal.client && self.store.live_stream(key).is_some());
            woken |= holds_stream;
        }
        woken
    }
}

impl Drop for StreamWait<'_> {
    fn drop(&mut self) {
        let mut waiters = self.store.stream_waiters.borrow_mut();
        for (key, _) in &self.keys {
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
    /// from its key (see [`Served::pop`]).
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

    /// Drops the IDMP IIDs that have expired at `now_ms` from every stream
    /// that holds any, as Redis' `handleExpiredIdmpEntries` does every
    /// second, so a stream no one writes frees them too. A replica does it
    /// by its own clock, as in Redis: a duplicate its leader still finds
    /// arrives with `*`, which applies as a duplicate whether or not the
    /// IID is still tracked here (see [`Store::xadd_with`]). As in Redis,
    /// this is not a change for `WATCH`.
    pub fn expire_idmp(&self, now_ms: u64) {
        // Nothing expires while the leader's writes or the AOF apply.
        if self.expiry_mode() == ExpiryMode::Ignore {
            return;
        }
        let mut entries = self.entries.borrow_mut();
        self.idmp_keys.borrow_mut().retain(|key| {
            match entries.get_mut(key).map(|entry| &mut entry.value) {
                Some(Value::Stream(stream)) => stream.idmp_expire(now_ms),
                _ => false,
            }
        });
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

    /// Mark `key` as ready for the `BLPOP`s waiting on it, if any, to be
    /// served by [`Store::serve_blocked_lists`].
    pub(super) fn mark_list_ready(&self, key: &str) {
        if !self.list_waiters.borrow().contains_key(key) {
            return;
        }
        if self.ready_set.borrow_mut().insert(key.to_owned()) {
            self.ready_lists.borrow_mut().push(key.to_owned());
            self.list_pending();
        }
    }

    /// Serve the `BLPOP`s blocked on keys pushed to since the last call, as
    /// Redis does once a command or a whole transaction has run. Each ready
    /// key, in the order it became ready, gives its elements to its waiters,
    /// oldest first, for as long as it has both. An element goes to its
    /// waiter now, so no later command can take it or give it to another
    /// waiter. Each pop is recorded for [`Store::take_list_effects`].
    ///
    /// Then the `XREAD`s blocked on keys a client signalled are served, as
    /// [`Store::serve_blocked_streams`] describes.
    pub fn serve_blocked_lists(&self) {
        self.while_serving(|| loop {
            let ready = std::mem::take(&mut *self.ready_lists.borrow_mut());
            if ready.is_empty() {
                return;
            }
            self.ready_set.borrow_mut().clear();
            for key in ready {
                self.serve_list(&key);
            }
        });
        self.serve_blocked_streams();
    }

    /// Serve the `XREAD`s blocked on keys a client signalled since the last
    /// call, as Redis' `handleClientsBlockedOnKeys` does once a command
    /// has run. For each such key that still holds a stream, each reader
    /// waiting on it, oldest first, runs its read again now. One that
    /// finds entries, or fails on a key of another type, is served that
    /// result, which it takes when it runs, so later commands cannot trim
    /// or delete what it was given. One that finds nothing keeps waiting.
    /// An expired key reads as missing and is left in place. A reader is
    /// read for at most once in a pass, however many of its keys are
    /// ready: reads change nothing, so a second would find the same.
    fn serve_blocked_streams(&self) {
        let ready = std::mem::take(&mut *self.ready_streams.borrow_mut());
        if ready.is_empty() {
            return;
        }
        self.ready_stream_set.borrow_mut().clear();
        let mut read_for: HashSet<*const StreamServe, RandomState> = HashSet::default();
        for key in ready {
            if !matches!(self.peek_stream(&key), Ok(Some(_))) {
                continue;
            }
            let mut readers: Vec<(StreamSender, Rc<StreamServe>)> = Vec::new();
            if let Some(list) = self.stream_waiters.borrow().get(&key) {
                readers.extend(
                    list.values()
                        .map(|(_, tx, serve)| (tx.clone(), Rc::clone(serve))),
                );
            }
            for (tx, serve) in readers {
                if serve.served.borrow().is_some() || !read_for.insert(Rc::as_ptr(&serve)) {
                    continue;
                }
                let read = serve
                    .starts
                    .iter()
                    .map(|(key, start)| Ok((key.as_str(), *start, self.read_stream_in_place(key)?)))
                    .collect::<Result<Vec<_>>>()
                    .map(|streams| {
                        Self::read_streams_after(streams, serve.limits)
                            .into_iter()
                            .map(|(key, value)| (key.to_owned(), value))
                            .collect::<Vec<_>>()
                    });
                if read.as_ref().is_ok_and(Vec::is_empty) {
                    continue;
                }
                *serve.served.borrow_mut() = Some(read);
                // A full channel already holds a wake-up the reader has
                // not run for yet.
                let _ = tx.try_send(());
            }
        }
    }

    /// Give the elements of `key` to the `BLPOP`s waiting on it, oldest
    /// first, until either runs out. A waiter past its deadline when its
    /// turn comes is removed unserved, as Redis times it out first; its own
    /// timer then ends its wait. A key that no longer holds a list serves
    /// no one.
    ///
    /// The elements are sent once all are popped, the last popped first.
    /// The waiters then run in that order, so those whose clients are gone
    /// put their elements back last first, each one at the head of the
    /// list, which costs no more than the element itself.
    fn serve_list(&self, key: &str) {
        let mut served = Vec::new();
        loop {
            let Some(waiter) = self
                .list_waiters
                .borrow()
                .get(key)
                .and_then(VecDeque::front)
                .cloned()
            else {
                break;
            };
            // Its own timer, or its connection, then ends its wait.
            if waiter
                .deadline
                .is_some_and(|deadline| deadline <= Instant::now())
                || waiter.client.gone()
            {
                self.remove_list_waiter(&waiter);
                continue;
            }
            let expiry = self
                .entries
                .borrow()
                .get(key)
                .and_then(|entry| entry.expiry);
            let Ok(Some((_, value))) = self.pop_first(&[key]) else {
                break;
            };
            let pop = self.take_returned(key);
            waiter.client.served();
            // Its first and only element: it is in no queue now.
            self.remove_list_waiter(&waiter);
            let mut lists = self.list_effects.borrow_mut();
            let index = lists.effects.len();
            lists.effects.push(ListEffect::Popped(key.to_owned()));
            lists.served.push((index, Rc::clone(&waiter)));
            drop(lists);
            self.in_flight
                .borrow_mut()
                .entry(key.to_owned())
                .or_default()
                .held += 1;
            // Taken at the pop: a later pop may find the list expired and
            // drop it, which makes this one final too.
            served.push((waiter, value, expiry, pop, self.changes.get()));
        }
        for (waiter, value, expiry, pop, changes) in served.into_iter().rev() {
            let served = Served {
                key: key.to_owned(),
                expiry,
                changes,
                pop,
            };
            // A wait that ended without removing itself: the element goes
            // back as if its waiter had dropped.
            if let Err(err) = waiter.tx.try_send((key.to_owned(), value)) {
                let (_, value) = err.into_inner();
                self.return_list_element(value, &served);
                self.release_in_flight(key);
            } else {
                waiter.served_at.set(Some(served));
            }
        }
    }

    /// One element popped from `key` for a waiter has been taken, or put
    /// back, or will not be: the list is forgotten once none is left.
    fn release_in_flight(&self, key: &str) {
        let mut in_flight = self.in_flight.borrow_mut();
        if let Some(list) = in_flight.get_mut(key) {
            list.held -= 1;
            if list.held == 0 {
                in_flight.remove(key);
            }
        }
    }

    /// Count a change to `key` against the elements popped from it for
    /// waiters (see [`InFlight::changed_at`]).
    fn list_changed(&self, key: &str) {
        if !self.serving.get() {
            self.list_replaced(key);
        }
    }

    /// [`Store::list_changed`], even while serving: the elements popped
    /// from `key` before stay popped.
    fn list_replaced(&self, key: &str) {
        if let Some(list) = self.in_flight.borrow_mut().get_mut(key) {
            list.changed_at = self.changes.get();
            list.runs.clear();
        }
    }

    /// [`Store::list_changed`] for every list, as when the keyspace is
    /// flushed or swapped.
    fn all_lists_changed(&self) {
        for list in self.in_flight.borrow_mut().values_mut() {
            list.changed_at = self.changes.get();
            list.runs.clear();
        }
    }

    /// Make every element popped for a waiter that has not taken it yet
    /// stay popped, as when the server becomes a replica: its pop went to
    /// the replicas and the AOF, and the dataset now follows another
    /// leader, which a put-back would not reach.
    pub fn end_returns(&self) {
        self.changes.set(self.changes.get() + 1);
        self.all_lists_changed();
    }

    /// Where the element just popped from the head of `key` stands in the
    /// order of the pops from it: where the first element put back there
    /// stood, if any, or else after every element popped before, as are
    /// the elements never popped.
    fn take_returned(&self, key: &str) -> u64 {
        let returned = self
            .in_flight
            .borrow_mut()
            .get_mut(key)
            .and_then(|list| list.runs.pop_front());
        if let Some(pop) = returned {
            return pop;
        }
        let pop = self.next_pop.get();
        self.next_pop.set(pop + 1);
        pop
    }

    /// Remove `waiter` from the queue of every key it waits on.
    fn remove_list_waiter(&self, waiter: &ListWaiter) {
        let mut waiters = self.list_waiters.borrow_mut();
        for key in &waiter.keys {
            if let Some(queue) = waiters.get_mut(key) {
                // Ordered by ID, so its entries (more than one if the key
                // was named twice) are found without a scan.
                let start = queue.partition_point(|w| w.id < waiter.id);
                let end = queue.partition_point(|w| w.id <= waiter.id);
                queue.drain(start..end);
                if queue.is_empty() {
                    waiters.remove(key);
                }
            }
        }
    }

    /// Put back an element popped for a `BLPOP` that ended before taking
    /// it, at the head of its list, behind the elements put back before it
    /// that had been popped before it, and serve that list again. Elements
    /// popped together and put back in any order thus return to the order
    /// they were popped in. Nothing goes back if the list changed since the
    /// pop. A list the pop emptied is created again with the expiry it had,
    /// unless that has passed, when the element is dropped with the list,
    /// as in Redis it would have expired with it.
    fn return_list_element(&self, value: String, served: &Served) {
        let key = served.key.as_str();
        let at = match self.in_flight.borrow().get(key) {
            Some(list) if list.changed_at <= served.changes => {
                list.runs.partition_point(|&pop| pop < served.pop)
            }
            _ => return,
        };
        self.list_pending();
        self.while_serving(|| {
            let mut recreated = false;
            // The elements a change still open already holds need no copy.
            let open = self.open_return(key);
            let from = open.map_or(0, |len| len.min(at));
            let ahead = if at == 0 {
                // Created only if absent: a list present, even one that
                // expires as it is looked up, is only pushed to.
                let now = self.now_ms();
                let live = served.expiry.is_none_or(|expiry| expiry.get() >= now);
                let absent = !self.entries.borrow().contains_key(key);
                let pushed = self.push_front(key, value.clone(), absent && live);
                if pushed && absent {
                    if let Some(entry) = self.entries.borrow_mut().get_mut(key) {
                        entry.expiry = served.expiry;
                    }
                    recreated = true;
                }
                pushed.then(Vec::new)
            } else {
                // The list holds those elements: nothing changed since.
                let put_back = |list: &mut ListRecord| {
                    let ahead: Vec<String> = (0..at).map_while(|_| list.pop_front()).collect();
                    debug_assert_eq!(ahead.len(), at, "the list holds the run");
                    // Never so, but if it were, the change would not match.
                    let copies = (ahead.len() == at).then(|| ahead[from..].to_vec());
                    // The pops may have made it a listpack again.
                    let back = copies.as_ref().map(|_| value.as_str());
                    list.before_push(back.into_iter().chain(ahead.iter().map(String::as_str)));
                    if copies.is_some() {
                        list.push_front(value.clone());
                    }
                    for element in ahead.into_iter().rev() {
                        list.push_front(element);
                    }
                    Ok((copies, true))
                };
                self.with_value_get_mut(key, put_back).ok().flatten()
            };
            let Some(ahead) = ahead else {
                return;
            };
            // A change of its own: a save since the pop, which counted
            // one, holds the list without the element.
            self.dirtied(1);
            // Still open only if putting it back dropped no expired key,
            // whose `DEL` must then come before this change.
            let open = open.and(self.open_return(key));
            if let Some(list) = self.in_flight.borrow_mut().get_mut(key) {
                list.runs.insert(at, served.pop);
            }
            // A change that creates the list, or replaces elements, which
            // may be all it holds, sends its expiry too.
            let current = self
                .entries
                .borrow()
                .get(key)
                .and_then(|entry| entry.expiry);
            let mut lists = self.list_effects.borrow_mut();
            match (open, lists.effects.last_mut()) {
                (
                    Some(len),
                    Some(ListEffect::Returned {
                        replaced,
                        head,
                        expiry,
                        ..
                    }),
                ) => {
                    if at <= len {
                        head.insert(at, value);
                    } else {
                        // It goes behind elements put back by changes
                        // already taken: they come off the list too.
                        *replaced += at - len;
                        head.extend(ahead);
                        head.push_back(value);
                        *expiry = current;
                    }
                }
                _ => lists.effects.push(ListEffect::Returned {
                    key: key.to_owned(),
                    replaced: at,
                    head: ahead.into_iter().chain([value]).collect(),
                    expiry: if recreated || at > 0 { current } else { None },
                }),
            }
            drop(lists);
            self.returned_effect_at.set(self.changes.get());
            self.serve_list(key);
        });
    }

    /// The length of the `head` of the last list change not yet taken, if
    /// it put elements back at the head of `key` and nothing happened
    /// since: no pop, no write and no key dropped on expiry. The list then
    /// starts with that `head`, and an element put back now can join it.
    fn open_return(&self, key: &str) -> Option<usize> {
        let lists = self.list_effects.borrow();
        let Some(ListEffect::Returned {
            key: last, head, ..
        }) = lists.effects.last()
        else {
            return None;
        };
        let expired_since = lists
            .expired
            .last()
            .is_some_and(|&(at, _)| at >= lists.effects.len());
        (last == key && !expired_since && self.returned_effect_at.get() == self.changes.get())
            .then_some(head.len())
    }

    /// Whether every list change and expired key's `DEL` has been taken
    /// for propagation: nothing the replicas could still miss, as a
    /// `FAILOVER` must find before it hands over. An element popped for a
    /// waiter that has not taken it yet does not count: the hand-over
    /// makes it final (see [`Store::end_returns`]).
    #[must_use]
    pub fn list_effects_taken(&self) -> bool {
        self.list_effects.borrow().is_empty()
    }

    /// Whether the list changes not yet taken put elements back and served
    /// no waiter. Their propagation can then wait for other elements put
    /// back to join them; a served waiter must instead learn where its pop
    /// ends before it runs (see [`ListEffects::sent_at`]).
    pub fn only_returns_pending(&self) -> bool {
        let lists = self.list_effects.borrow();
        lists.served.is_empty()
            && lists
                .effects
                .iter()
                .any(|effect| matches!(effect, ListEffect::Returned { .. }))
    }

    /// Run `f` without counting its changes in [`Store::changes`]: those
    /// made in serving `BLPOP`s and putting their elements back do not
    /// stop other served elements from going back.
    fn while_serving(&self, f: impl FnOnce()) {
        let outer = self.serving.replace(true);
        f();
        self.serving.set(outer);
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

    /// Push `value` at the head of the list at `key`, unless the key holds
    /// another type, or is absent and `create` is false. Returns whether it
    /// did.
    fn push_front(&self, key: &str, value: String, create: bool) -> bool {
        let push = |list: &mut ListRecord| {
            list.before_push([value.as_str()]);
            list.push_front(value);
            Ok((true, true))
        };
        let pushed = if create {
            self.with_value_mut(key, push)
        } else {
            self.with_value_get_mut(key, push)
        };
        pushed.unwrap_or(false)
    }

    /// The list changes made for blocked `BLPOP`s, and the keys dropped
    /// on access because they had expired, since the last call, for the
    /// caller to propagate (see [`ListEffects::expired`]). Taken together,
    /// so the place of each key among the changes stays valid.
    pub fn take_list_effects(&self) -> ListEffects {
        std::mem::take(&mut *self.list_effects.borrow_mut())
    }

    /// Take this database's list changes, as [`Store::take_list_effects`],
    /// and take it off [`Shared::pending`] unless it still has lists ready
    /// for blocked `BLPOP`s, or keys the leader signalled for blocked
    /// `XREAD`s, that are yet to be handled. Returns the changes, and
    /// whether it stays pending.
    pub(super) fn take_pending(&self) -> (ListEffects, bool) {
        let effects = self.take_list_effects();
        let pending = !self.ready_lists.borrow().is_empty()
            || !self.ready_streams.borrow().is_empty()
            || !self.leader_signalled.borrow().is_empty();
        self.listed.set(pending);
        (effects, pending)
    }

    /// Whether the list changes not yet taken served a blocked `BLPOP`, and
    /// whether they put elements back (see [`Store::only_returns_pending`]).
    pub(super) fn pending_serves_and_returns(&self) -> (bool, bool) {
        let lists = self.list_effects.borrow();
        let returned = lists
            .effects
            .iter()
            .any(|effect| matches!(effect, ListEffect::Returned { .. }));
        (!lists.served.is_empty(), returned)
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
        self.dirtied(1);
        let entry = Entry::new(Value::String(value), expiry);
        entry.touch(self.lru_clock());
        let old = self.entries.borrow_mut().insert(Key::from(key), entry);
        if let Some(old) = old {
            self.free_value(old.value);
        }
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn rpush(&self, key: &str, elements: &[&str]) -> Result<i64> {
        let len = self.with_value_mut(key, |list: &mut ListRecord| {
            list.before_push(elements.iter().copied());
            for element in elements {
                list.push_back(element.to_string());
            }
            Ok((list.len(), true))
        })?;
        self.dirtied(elements.len());
        self.mark_list_ready(key);
        Ok(i64::try_from(len).unwrap_or(i64::MAX))
    }

    /// Pop from the first non-empty list of `keys`, waiting up to `timeout`
    /// seconds (0 waits forever). `before_wait` runs before it waits, so
    /// the caller can propagate keys dropped on expiry by the lookup. An
    /// element found at once is for the caller to propagate; a blocked call
    /// gets the element that [`Store::serve_blocked_lists`] popped and
    /// recorded for it. While it waits, `client` tells whether its client
    /// is known to be gone, so that it is not served, and learns when it
    /// is served.
    ///
    /// # Errors
    /// Returns `WrongType` if any key holds a non-list value, or the error
    /// of `before_wait`.
    pub async fn blpop(
        &self,
        keys: &[&str],
        timeout: f64,
        mut before_wait: impl FnMut() -> Result<()>,
        client: Box<dyn BlockedClient>,
    ) -> Result<Option<Popped>> {
        let deadline = if timeout > 0.0 {
            Some(Instant::now() + Duration::from_secs_f64(timeout))
        } else {
            None
        };
        if let Some((key, value)) = self.pop_first(keys)? {
            return Ok(Some(Popped {
                key,
                value,
                served: false,
                sent: None,
                logged: None,
            }));
        }

        before_wait()?;
        let mut wait = ListWait::register(self, keys, deadline, client);
        // Queued until served, so a sender outlives the wait.
        let served = match deadline {
            None => wait.rx.recv().await,
            // An element served before the deadline is taken even if this
            // runs after it: as in Redis, it is already this waiter's.
            Some(deadline) => time::timeout_at(deadline, wait.rx.recv())
                .await
                .ok()
                .flatten(),
        };
        Ok(served.map(|(key, value)| Popped {
            key,
            value,
            served: true,
            sent: wait.waiter.sent.take(),
            logged: wait.waiter.logged.take(),
        }))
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
                self.dirtied(1);
                return Ok(Some((key.to_owned(), val)));
            }
        }
        Ok(None)
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn lpop(&self, key: &str, count: usize) -> Result<Vec<String>> {
        self.with_value_get_mut(key, |list: &mut ListRecord| {
            // The count is the client's, so it must not size the buffer.
            let count = count.min(list.len());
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
        .inspect(|popped| self.dirtied(popped.len()))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn lpush(&self, key: &str, elements: &[&str]) -> Result<i64> {
        let len = self.with_value_mut(key, |list: &mut ListRecord| {
            list.before_push(elements.iter().copied());
            for element in elements {
                list.push_front(element.to_string());
            }
            Ok((list.len(), true))
        })?;
        self.dirtied(elements.len());
        self.mark_list_ready(key);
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

    /// `XADD` with its options: unless the stream exists, `None` if
    /// `no_mkstream`; otherwise what it did. `idmp` is the producer and IID
    /// of `IDMP` or `IDMPAUTO`: for an ID of `*`, an IID the producer
    /// already added returns that entry instead of appending. An explicit
    /// ID, which only the leader or the AOF sends with them, always appends.
    /// From the leader or the AOF, `*` with them never appends: it returns
    /// the entry if the IID is still tracked here, and `None` otherwise.
    ///
    /// # Errors
    /// Returns `WrongType` or an `XADD` error from `StreamRecord::add`.
    pub fn xadd_with(
        &self,
        key: &str,
        entry_id: XAddId,
        values: StreamFields,
        no_mkstream: bool,
        trim: Option<&Trim>,
        idmp: Option<(&[u8], &[u8])>,
    ) -> Result<Option<XAdded>> {
        // Applying the leader's writes or the AOF, IIDs expire by the time
        // of the entries appended, which is the leader's clock when it
        // appended them, so they expire about as they did there. An entry
        // the leader dated ahead of its clock does not count past the clock
        // here, which is about the leader's when it is applied live.
        let replaying = self.expiry_mode() == ExpiryMode::Ignore;
        // A leader, Redis or this one, gives a new entry its ID before it
        // propagates it, so `*` with `IDMP` or `IDMPAUTO` from the leader
        // or the AOF is a duplicate the leader found. The IID may have
        // expired here first: by the entries applied since, while the
        // leader's cron had not yet expired it, or by this replica's own
        // clock. It is still a duplicate: it appends and creates nothing.
        let leader_duplicate = replaying && idmp.is_some() && entry_id == XAddId::Auto;
        // As in Redis, where `*` reads `commandTimeSnapshot` and IIDs expire
        // by `server.mstime`, which a command sets to the same time.
        let now = self.now_ms();
        // As in Redis, a duplicate counts as a change, though nothing is
        // appended.
        let duplicate = Cell::new(false);
        let add = |stream: &mut StreamRecord| {
            let clock = (!replaying).then_some(now);
            if let Some((pid, iid)) = idmp.filter(|_| entry_id == XAddId::Auto) {
                if let Some(id) = stream.idmp_duplicate(pid, iid, clock) {
                    // As in Redis, a duplicate does not count as a change
                    // for `WATCH`.
                    duplicate.set(true);
                    return Ok((Some(XAdded::Duplicate(id)), false));
                }
                if leader_duplicate {
                    stream.idmp_count_duplicate();
                    duplicate.set(true);
                    return Ok((None, false));
                }
            }
            let id = stream.add(entry_id, values, now)?;
            if let Some((pid, iid)) = idmp {
                let clock = clock.unwrap_or_else(|| id.parts().0.min(now));
                stream.idmp_record(pid, iid, id, clock);
            }
            let trimmed = trim.map(|trim| stream.trim(trim));
            Ok((Some(XAdded::New { id, trimmed }), true))
        };
        let added = if no_mkstream || leader_duplicate {
            self.with_value_get_mut(key, add)?
        } else {
            self.with_value_mut(key, add)?
        };
        if duplicate.get() || matches!(added, Some(XAdded::New { .. })) {
            // Entries trimmed by the same `XADD` do not count, as in Redis.
            self.dirtied(1);
        }
        if let Some(XAdded::New { .. }) = &added {
            if idmp.is_some() {
                self.idmp_keys.borrow_mut().insert(Key::from(key));
            }
            // A replica may append the leader's entry to a stream that
            // expired here but whose `DEL` has not arrived, or the stream
            // may expire before a woken reader runs. As in Redis, which
            // looks the key up as the leader's client once the leader's
            // command ends, the stream still counts and the read runs
            // again: it finds the stream missing, and keeps waiting unless
            // another key fails it. A client's entry is checked only when
            // the reader runs, so a stream that expires before then does
            // not serve it.
            self.notify_stream_waiters(key);
        }
        Ok(added)
    }

    /// `XCFGSET`: applies `params`, the `IDMP-DURATION` and `IDMP-MAXSIZE`
    /// given or the error parsing them, to the stream at `key`. The key is
    /// looked up first, as in Redis, so a missing key or one of another
    /// type takes precedence over a bad parameter. Returns whether anything
    /// changed. As in Redis, a change does not count for `WATCH`.
    ///
    /// # Errors
    /// Returns `NoSuchKey`, `WrongType`, or the error in `params`.
    pub fn xcfgset(&self, key: &str, params: Result<(Option<u64>, Option<u64>)>) -> Result<bool> {
        let changed = self.with_value_get_mut(key, |stream: &mut StreamRecord| {
            let (duration, max_size) = params?;
            Ok((Some(stream.idmp_configure(duration, max_size)), false))
        })?;
        if changed == Some(true) {
            self.dirtied(1);
        }
        changed.ok_or_else(|| RedisError::NoSuchKey.into())
    }

    /// `XTRIM`: trims the stream at `key`, if there is one.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-stream value.
    pub fn xtrim(&self, key: &str, trim: &Trim) -> Result<Trimmed> {
        self.with_value_get_mut(key, |stream: &mut StreamRecord| {
            let trimmed = stream.trim(trim);
            let changed = trimmed.deleted > 0;
            Ok((trimmed, changed))
        })
        .inspect(|trimmed| self.dirtied(trimmed.deleted))
    }

    /// A plain `XADD`, with the ID as `XADD` spells it.
    ///
    /// # Errors
    /// Returns `InvalidStreamId`, or an error from `xadd_with`.
    #[cfg(test)]
    pub fn add_stream_entry(
        &self,
        key: &str,
        entry_id: &str,
        values: StreamFields,
    ) -> Result<StreamEntryId> {
        match self.xadd_with(key, entry_id.parse()?, values, false, None, None)? {
            Some(XAdded::New { id, .. }) => Ok(id),
            _ => bail!("XADD creates a missing stream"),
        }
    }

    /// `XRANGE` from bounds as it takes them.
    ///
    /// # Errors
    /// Returns an error from `StreamEntryId::parse_range` or `stream_range`.
    #[cfg(test)]
    pub fn get_range_stream_entries(
        &self,
        key: &str,
        start: &str,
        end: &str,
        rev: bool,
    ) -> Result<StreamValue> {
        let (start, end) = StreamEntryId::parse_range(start, end)?;
        let entries = self.stream_range(key, start, end, rev, None)?;
        Ok(entries.unwrap_or_default())
    }

    /// Wake every `XREAD` on `key`, which just got an entry or was loaded
    /// from a snapshot. As Redis
    /// signals the key whatever the entry's ID, a reader whose start is
    /// past it runs again too, and so fails if another of its keys now
    /// holds another type. Each stays registered until its read ends,
    /// since what it reads when it runs may still be nothing.
    pub(super) fn notify_stream_waiters(&self, key: &str) {
        let waiters = self.stream_waiters.borrow();
        let Some(list) = waiters.get(key) else {
            return;
        };
        let by_leader = self.expiry_mode() == ExpiryMode::Ignore;
        // Each of the key's waiters is signalled at once, so the first
        // tells whether the key is already listed for this command.
        let listed = list
            .values()
            .next()
            .is_some_and(|(ready, _, _)| ready.get().leader_pending);
        if by_leader && !listed {
            self.leader_signalled.borrow_mut().push(key.to_owned());
            self.list_pending();
        }
        if !by_leader && self.ready_stream_set.borrow_mut().insert(key.to_owned()) {
            self.ready_streams.borrow_mut().push(key.to_owned());
            self.list_pending();
        }
        for (ready, tx, _) in list.values() {
            let mut signal = ready.get();
            if by_leader {
                signal.leader_pending = true;
            } else {
                signal.client = true;
            }
            ready.set(signal);
            // A full channel holds a wake-up the reader has not run for
            // yet, and one read serves both.
            let _ = tx.try_send(());
        }
    }

    /// The stream at `key`, or `None` if the key is absent, has expired, or
    /// holds another type.
    fn live_stream(&self, key: &str) -> Option<Arc<StreamRecord>> {
        match &self.live_untouched(key)?.value {
            Value::Stream(stream) => Some(Arc::clone(stream)),
            _ => None,
        }
    }

    /// The leader's command, or block, that the follower applied has
    /// ended. As Redis' `handleClientsBlockedOnKeys` does then for the
    /// leader's client, each key it signalled is looked up while expired
    /// keys still count, and a reader on a key that holds a stream now
    /// is to run its read again. Returns whether any is, so the follower
    /// lets those readers run before it applies the next command, against
    /// the keyspace this one left.
    #[must_use]
    pub fn end_leader_command(&self) -> bool {
        let keys = self.leader_signalled.take();
        let waiters = self.stream_waiters.borrow();
        let mut woke = false;
        for key in keys {
            let Some(list) = waiters.get(&key) else {
                continue;
            };
            let holds_stream = self.holds_stream(&key);
            for (ready, _, _) in list.values() {
                let mut signal = ready.get();
                if signal.leader_pending {
                    signal.leader_pending = false;
                    signal.leader_woke |= holds_stream;
                    woke |= holds_stream;
                    ready.set(signal);
                }
            }
        }
        woke
    }

    /// Whether `key` holds a stream, expired or not, as the leader's client
    /// sees it. Nothing is dropped, so only the leader's signals use it.
    fn holds_stream(&self, key: &str) -> bool {
        self.entries
            .borrow()
            .get(key)
            .is_some_and(|entry| matches!(entry.value, Value::Stream(_)))
    }

    /// Whether the blocked `XREAD` that gave `ready` would be served if its
    /// read ran again now, as Redis runs it right after the command that
    /// signals one of its keys: a key was signalled since it last ran, as
    /// [`StreamWait::woken_by_stream`] checks, and the read finds entries
    /// or fails. Nothing is changed: an expired key reads as missing but
    /// is not dropped, and no signal is cleared.
    #[must_use]
    pub fn stream_read_ready(&self, ready: &StreamReady) -> bool {
        if ready.serve.served.borrow().is_some() {
            return true;
        }
        let woken = ready.signals.iter().any(|(key, signal)| {
            let signal = signal.get();
            signal.leader_woke
                || (signal.leader_pending && self.holds_stream(key))
                || (signal.client && matches!(self.peek_stream(key), Ok(Some(_))))
        });
        if !woken {
            return false;
        }
        ready
            .serve
            .starts
            .iter()
            .map(|(key, start)| Ok((key.as_str(), *start, self.peek_stream(key)?)))
            .collect::<Result<Vec<_>>>()
            .map_or(true, |streams| {
                !Self::read_streams_after(streams, ready.serve.limits).is_empty()
            })
    }

    /// [`peek_stream`](Self::peek_stream), counting an access to a key
    /// that has not expired, as the read Redis runs for a served `XREAD`
    /// does.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-stream value.
    fn read_stream_in_place(&self, key: &str) -> Result<Option<Arc<StreamRecord>>> {
        if let Some(entry) = self.entries.borrow().get(key) {
            if !self.expired(entry) {
                entry.touch(self.lru_clock());
            }
        }
        self.peek_stream(key)
    }

    /// [`stream_to_read`](Self::stream_to_read), but an expired key is
    /// left in place rather than dropped.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-stream value.
    fn peek_stream(&self, key: &str) -> Result<Option<Arc<StreamRecord>>> {
        match self.entries.borrow().get(key) {
            Some(entry) if self.expired(entry) => Ok(None),
            Some(Entry {
                value: Value::Stream(stream),
                ..
            }) => Ok(Some(Arc::clone(stream))),
            Some(_) => bail!(RedisError::WrongType),
            None => Ok(None),
        }
    }

    /// The stream at `key` for `XREAD` to read, or `None` if the key is
    /// absent or has expired, which reads as a stream never created.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-stream value.
    fn stream_to_read(&self, key: &str) -> Result<Option<Arc<StreamRecord>>> {
        match self.live(key).as_deref() {
            Some(Entry {
                value: Value::Stream(stream),
                ..
            }) => Ok(Some(Arc::clone(stream))),
            Some(_) => bail!(RedisError::WrongType),
            None => Ok(None),
        }
    }

    /// The entries of each `(key, start, stream)` in `streams` after its
    /// start, in order, within `limits`, leaving out streams that are
    /// missing or have no entry after their start. Once the reply is full,
    /// no further stream is taken from `streams`.
    fn read_streams_after<'k>(
        streams: impl IntoIterator<Item = (&'k str, StreamEntryId, Option<Arc<StreamRecord>>)>,
        limits: XReadLimits,
    ) -> Vec<(&'k str, StreamValue)> {
        let mut budget = XReadBudget::new(limits);
        let mut res = Vec::new();
        let mut streams = streams.into_iter();
        while !budget.is_spent() {
            let Some((key, start, stream)) = streams.next() else {
                break;
            };
            if let Some(found) = stream.and_then(|s| s.entries_after(key, start, &mut budget)) {
                res.push((key, found));
            }
        }
        res
    }

    /// The ID an `XREAD` reads after for `start_id`, given the stream's last
    /// ID and its newest entry's ID.
    ///
    /// # Errors
    /// Returns an error if `start_id` is not `$`, `+` or a valid ID.
    fn stream_start(
        start_id: &str,
        last: StreamEntryId,
        newest: Option<StreamEntryId>,
    ) -> Result<StreamEntryId> {
        // Redis compares the ID as a C string, which ends at a NUL.
        Ok(match until_nul(start_id) {
            "$" => last,
            // The newest entry, which the last ID may be past once entries
            // were trimmed; with none, any entry, as after `0`.
            "+" => newest.and_then(StreamEntryId::prev).unwrap_or_default(),
            _ => StreamEntryId::parse_strict(start_id)?,
        })
    }

    /// `XLEN`: the number of entries in the stream at `key`, or 0 if the
    /// key is absent or has expired.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-stream value.
    pub fn xlen(&self, key: &str) -> Result<i64> {
        let Some(entry) = self.live(key) else {
            return Ok(0);
        };
        let Value::Stream(stream) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(i64::try_from(stream.len()).unwrap_or(i64::MAX))
    }

    /// The entries of the stream at `key` from `start` to `end`, inclusive,
    /// newest first if `rev`, as `XREVRANGE` returns them, and at most
    /// `count` of them; `None` if the key is missing.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-stream value.
    pub fn stream_range(
        &self,
        key: &str,
        start: StreamEntryId,
        end: StreamEntryId,
        rev: bool,
        count: Option<usize>,
    ) -> Result<Option<StreamValue>> {
        let Some(entry) = self.live(key) else {
            return Ok(None);
        };
        let Value::Stream(stream) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(Some(stream.range_count(start, end, rev, count)))
    }

    /// The entries of each `(key, start)` in `streams` after its start, in
    /// argument order, leaving out streams with no entry after their start.
    /// A key named twice answers once per start, as in Redis. The reply
    /// keeps within `limits`, as `XREAD`'s `COUNT`, `MAXCOUNT` and `MAXSIZE`
    /// ask: once it is full, no further stream is read, and a stream whose
    /// name fills it answers with no entries, as in Redis.
    ///
    /// `before_wait` runs each time the read is about to block, so the
    /// caller can propagate keys found expired meanwhile.
    ///
    /// # Errors
    /// Returns `WrongType` if a key holds a non-stream value,
    /// `InvalidStreamId` from `StreamEntryId::parse_strict`, or what
    /// `before_wait` returns.
    pub async fn get_bulk_stream_entries<'k>(
        &self,
        streams: &[(&'k str, &str)],
        block_option: XReadBlockType,
        limits: XReadLimits,
        before_wait: impl FnMut() -> Result<()>,
    ) -> Result<Vec<(&'k str, StreamValue)>> {
        self.read_streams_blocking(streams, block_option, limits, before_wait, |_| {})
            .await
    }

    /// [`get_bulk_stream_entries`](Self::get_bulk_stream_entries), which
    /// gives `on_block`, once the read blocks, what it waits for. As Redis
    /// serves a blocked `XREAD` right after the `XADD` that wakes it,
    /// `CLIENT UNBLOCK` checks it with
    /// [`stream_read_ready`](Self::stream_read_ready) to find a reader
    /// that already has its entry.
    ///
    /// # Errors
    /// As for [`get_bulk_stream_entries`](Self::get_bulk_stream_entries).
    pub async fn read_streams_blocking<'k>(
        &self,
        streams: &[(&'k str, &str)],
        block_option: XReadBlockType,
        limits: XReadLimits,
        mut before_wait: impl FnMut() -> Result<()>,
        on_block: impl FnOnce(StreamReady),
    ) -> Result<Vec<(&'k str, StreamValue)>> {
        // `$` resolves once, at the call, so a woken read starts from the IDs
        // the call saw. As in Redis, every key's type and ID are checked
        // before any stream is read, so a reply that ends in an error is
        // never built. The first read uses the streams found here, so it
        // sees each key as live or expired just as its start did.
        let mut starts = Vec::with_capacity(streams.len());
        let mut found = Vec::with_capacity(streams.len());
        for &(key, start_id) in streams {
            // An expired stream reads as missing, like one never created.
            // As in Redis, the key's type is checked before its ID is
            // parsed.
            let stream = self.stream_to_read(key)?;
            let start = match &stream {
                Some(stream) => {
                    Self::stream_start(start_id, stream.last_entry_id(), stream.last_id())?
                }
                None => Self::stream_start(start_id, StreamEntryId::default(), None)?,
            };
            starts.push((key, start));
            found.push((key, start, stream));
        }

        let mut res = Self::read_streams_after(found, limits);
        if block_option == XReadBlockType::NoWait || !res.is_empty() {
            return Ok(res);
        }
        // Nothing was read, so every stream waits, a key named twice once.
        let mut keys: Vec<&str> = starts.iter().map(|&(key, _)| key).collect();
        keys.sort_unstable();
        keys.dedup();
        let (tx, mut rx) = mpsc::channel(1);
        // Removed again however the read ends: served, timed out, failed,
        // or dropped.
        let serve = Rc::new(StreamServe {
            starts: starts
                .iter()
                .map(|&(key, start)| (key.to_owned(), start))
                .collect(),
            limits,
            served: RefCell::new(None),
        });
        let waiting = StreamWait::register(self, &keys, &tx, Rc::clone(&serve));
        on_block(StreamReady {
            signals: waiting.keys.clone(),
            serve,
        });

        // What the read gave when a command served it, with the keys as
        // the caller named them.
        // The read gives keys in argument order, a key named twice twice,
        // so one walk through the arguments finds each.
        let served = |found: Vec<(String, StreamValue)>| {
            let mut names = starts.iter().map(|&(name, _)| name);
            found
                .into_iter()
                .filter_map(|(key, value)| Some((names.find(|&name| name == key)?, value)))
                .collect::<Vec<_>>()
        };
        // As in Redis, a reader is served right after the command that
        // signals one of its keys (see `serve_blocked_lists`), with what
        // its read found then, and takes that when it runs. Otherwise a
        // woken reader runs its read again, as the leader's signals wake
        // it: by the time it runs, the stream may have expired, been
        // deleted, or grown. If nothing is visible, it waits again, for
        // what is left of its timeout.
        let serve = async {
            before_wait()?;
            while rx.recv().await.is_some() {
                if let Some(found) = waiting.take_served() {
                    return found.map(served);
                }
                // As in Redis, which runs the whole command again, every
                // key's type is checked before any stream is read, so a key
                // that now holds another type fails the read, and the
                // limits apply afresh to each read.
                if waiting.woken_by_stream() {
                    let streams = starts
                        .iter()
                        .map(|&(key, start)| Ok((key, start, self.stream_to_read(key)?)))
                        .collect::<Result<Vec<_>>>()?;
                    res = Self::read_streams_after(streams, limits);
                    if !res.is_empty() {
                        break;
                    }
                }
                before_wait()?;
            }
            Ok(res)
        };

        match block_option {
            // A reader served just before its timeout still gets what it
            // was served, as Redis replied to it then.
            XReadBlockType::Wait(duration) => {
                time::timeout(duration, serve).await.unwrap_or_else(|_| {
                    waiting
                        .take_served()
                        .map_or(Ok(Vec::new()), |f| f.map(served))
                })
            }
            XReadBlockType::WaitIndefinitely => serve.await,
            XReadBlockType::NoWait => unreachable!(),
        }
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zadd(&self, key: &str, members: &[(f64, &str)]) -> Result<i64> {
        Ok(self.zadd_with(key, members, ZAddRules::default())?.added)
    }

    /// `ZADD` with its options. Under XX, a missing key stays missing.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value,
    /// `NanScore` if INCR would make a score NaN, and an error for INCR
    /// with more than one member.
    pub fn zadd_with(
        &self,
        key: &str,
        members: &[(f64, &str)],
        rules: ZAddRules,
    ) -> Result<ZAdded> {
        // Checked before any change: then only a NaN from INCR fails
        // midway, and with one member that failure changes nothing.
        if rules.incr && members.len() > 1 {
            bail!("ERR INCR option supports a single increment-element pair")
        }
        if members.iter().any(|(score, _)| score.is_nan()) {
            bail!(RedisError::NanScore)
        }
        // Nothing to add must not leave an empty set behind.
        if members.is_empty() {
            return Ok(ZAdded::default());
        }
        // One lookup for every member, so the key cannot expire midway.
        let add = |s: &mut SortedSetRecord| {
            s.before_zadd(members.len(), members[0].1.len());
            let mut done = ZAdded::default();
            for &(score, member) in members {
                match s.add_with(member, score, rules) {
                    Ok(ZAddOutcome::Skipped) => {}
                    Ok(ZAddOutcome::Added(score)) => {
                        done.added += 1;
                        done.score = Some(score);
                    }
                    Ok(ZAddOutcome::Updated(score)) => {
                        done.updated += 1;
                        done.score = Some(score);
                    }
                    Ok(ZAddOutcome::Kept(score)) => done.score = Some(score),
                    Err(NanScore) => bail!(RedisError::NanScore),
                }
            }
            let changed = done.added + done.updated > 0;
            Ok((done, changed))
        };
        let done = if rules.only == ZAddOnly::Existing {
            self.with_value_get_mut(key, add)
        } else {
            self.with_value_mut(key, add)
        };
        done.inspect(|done| self.dirtied(usize::try_from(done.added + done.updated).unwrap_or(0)))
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
        .inspect(|&removed| self.dirtied(usize::try_from(removed).unwrap_or(0)))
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
    use std::{future::Future, pin::Pin};

    use super::*;
    use crate::data::idmp;

    /// A change putting `head` back at the head of `k` in place of its
    /// first `replaced` elements.
    fn returned(replaced: usize, head: &[&str]) -> ListEffect {
        ListEffect::Returned {
            key: "k".into(),
            replaced,
            head: head.iter().map(|&element| element.to_owned()).collect(),
            expiry: None,
        }
    }

    /// The expired keys [`Store::take_list_effects`] returns, without
    /// their places.
    fn expired_keys(store: &Store) -> Vec<String> {
        let expired = store.take_list_effects().expired;
        expired.into_iter().map(|(_, key)| key).collect()
    }

    #[test]
    fn xadd_rejects_other_types() {
        let store = Store::default();
        store.set("s", Arc::from(&b"v"[..]), None);
        let err = store.add_stream_entry("s", "1-1", vec![("f".into(), "v".into())]);
        assert!(err.unwrap_err().to_string().starts_with("WRONGTYPE"));
        assert_eq!(store.type_("s"), "string");
    }

    /// How many IIDs the stream at `key` tracks, and how many duplicates
    /// it counted, if it ever used IDMP.
    fn idmp_counts(store: &Store, key: &str) -> Option<(usize, u64)> {
        let entries = store.entries.borrow();
        let Value::Stream(stream) = &entries.get(key)?.value else {
            return None;
        };
        stream
            .idmp()
            .map(|idmp| (idmp.iid_count(), idmp.duplicates()))
    }

    /// `XADD key IDMP p iid id f v`.
    fn idmp_xadd(store: &Store, key: &str, id: XAddId, iid: &str) -> Option<XAdded> {
        let fields = vec![("f".into(), "v".to_owned())];
        let idmp = Some((&b"p"[..], iid.as_bytes()));
        store.xadd_with(key, id, fields, false, None, idmp).unwrap()
    }

    /// A leader sends a duplicate it found with `*`. Applied after an entry
    /// that expired the IID here, as when the leader's cron has not yet
    /// expired it there, it still appends nothing, and on a missing key it
    /// creates nothing.
    #[test]
    fn a_replayed_duplicate_appends_nothing_even_if_its_iid_expired() {
        let store = Store::default();
        store.set_expiry_mode(ExpiryMode::Ignore);
        let at = |ms| XAddId::Exact(StreamEntryId::new(ms, 0));
        idmp_xadd(&store, "s", at(1_000), "i");
        // `IDMP-DURATION` after `1000-0`, so `i` expires.
        idmp_xadd(&store, "s", at(101_000), "j");
        assert_eq!(idmp_counts(&store, "s"), Some((1, 0)));
        assert!(idmp_xadd(&store, "s", XAddId::Auto, "i").is_none());
        assert_eq!(store.xlen("s").unwrap(), 2);
        // Counted, as the leader counted it.
        assert_eq!(idmp_counts(&store, "s"), Some((1, 1)));
        assert!(matches!(
            idmp_xadd(&store, "s", XAddId::Auto, "j"),
            Some(XAdded::Duplicate(id)) if id == StreamEntryId::new(101_000, 0)
        ));
        assert!(idmp_xadd(&store, "t", XAddId::Auto, "i").is_none());
        assert_eq!(store.type_("t"), "none");
    }

    /// The cron pass frees expired IIDs of a stream no one writes, and
    /// stops visiting a stream once it has none, or once it is gone.
    #[test]
    fn the_idmp_cron_frees_expired_iids_of_an_idle_stream() {
        let store = Store::default();
        let now = idmp::now_ms();
        idmp_xadd(&store, "s", XAddId::Auto, "i");
        idmp_xadd(&store, "gone", XAddId::Auto, "i");
        store.del(&["gone"]);
        let later = now + idmp::DEFAULT_DURATION * 1000 + 1000;
        // Nothing expires while the leader's writes or the AOF apply.
        store.set_expiry_mode(ExpiryMode::Ignore);
        store.expire_idmp(later);
        assert_eq!(idmp_counts(&store, "s"), Some((1, 0)));
        store.set_expiry_mode(ExpiryMode::Hide);
        store.expire_idmp(now);
        assert_eq!(idmp_counts(&store, "s"), Some((1, 0)));
        assert_eq!(store.idmp_keys.borrow().len(), 1);
        // A snapshot keeps the IIDs it shares.
        let shared = store.entries.borrow()["s"].value.clone();
        store.expire_idmp(later);
        assert_eq!(idmp_counts(&store, "s"), Some((0, 0)));
        assert!(store.idmp_keys.borrow().is_empty());
        let Value::Stream(shared) = shared else {
            unreachable!()
        };
        assert_eq!(shared.idmp().map(idmp::Idmp::iid_count), Some(1));
    }

    /// As in Redis, where `streamNextID` reads `commandTimeSnapshot` and
    /// IIDs expire by `server.mstime`, which a command sets to the same
    /// time, `XADD *` dates its entry, and expires IIDs, at the command
    /// time.
    #[test]
    fn xadd_runs_at_the_command_time() {
        let store = Store::default();
        let time = |ms| Some(NonZeroU64::new(ms).unwrap());
        store.set_command_time(time(5_000));
        assert!(matches!(
            idmp_xadd(&store, "s", XAddId::Auto, "i"),
            Some(XAdded::New { id, .. }) if id == StreamEntryId::new(5_000, 0)
        ));
        // A millisecond before its duration ends, `i` has not expired.
        store.set_command_time(time(5_000 + idmp::DEFAULT_DURATION * 1000 - 1));
        assert!(matches!(
            idmp_xadd(&store, "s", XAddId::Auto, "i"),
            Some(XAdded::Duplicate(id)) if id == StreamEntryId::new(5_000, 0)
        ));
        store.set_command_time(time(5_000 + idmp::DEFAULT_DURATION * 1000));
        assert!(matches!(
            idmp_xadd(&store, "s", XAddId::Auto, "i"),
            Some(XAdded::New { id, .. })
                if id == StreamEntryId::new(5_000 + idmp::DEFAULT_DURATION * 1000, 0)
        ));
        store.set_command_time(None);
    }

    /// Streams loaded with IIDs are visited too, so they expire unwritten.
    #[test]
    fn the_idmp_cron_visits_loaded_streams() {
        const IDMP_RDB: &[u8] = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/redis-8.12-idmp.rdb"
        ));
        let store = Store::default();
        store.load_rdb(IDMP_RDB).unwrap();
        assert_eq!(idmp_counts(&store, "s").map(|(iids, _)| iids), Some(4));
        // The fixture's IIDs last a second: the one stamped with the clock
        // when it was made has expired, and those after its far-future
        // entry have not.
        store.expire_idmp(idmp::now_ms());
        assert_eq!(idmp_counts(&store, "s").map(|(iids, _)| iids), Some(3));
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

    #[tokio::test]
    async fn serving_an_expired_key_drops_it_and_keeps_the_waiter() {
        let store = Rc::new(Store::default());
        let waits = Rc::new(Cell::new(0));
        tokio::task::LocalSet::new()
            .run_until(async {
                let blocked = tokio::task::spawn_local({
                    let (store, waits) = (Rc::clone(&store), Rc::clone(&waits));
                    async move {
                        store
                            .blpop(
                                &["k"],
                                0.0,
                                || {
                                    waits.set(waits.get() + 1);
                                    Ok(())
                                },
                                Box::new(|| false),
                            )
                            .await
                    }
                });
                tokio::task::yield_now().await;
                assert_eq!(waits.get(), 1);

                // Make the key ready, but leave an expired key to serve.
                store.rpush("k", &["v"]).unwrap();
                let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
                store.set("k", Arc::from(&b"v"[..]), past);
                store.serve_blocked_lists();
                assert_eq!(expired_keys(&store), ["k"]);
                tokio::task::yield_now().await;
                assert!(!blocked.is_finished());
                assert_eq!(waits.get(), 1);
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
                                XReadLimits::default(),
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
                assert_eq!(expired_keys(&store), ["s"]);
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
                    .blpop(
                        keys,
                        0.0,
                        || {
                            waiting.set(true);
                            Ok(())
                        },
                        Box::new(|| false),
                    )
                    .await
                    .map(pair)
                    .unwrap()
            }
        });
        // Registration follows `before_wait` with no await between them.
        while !waiting.get() {
            tokio::task::yield_now().await;
        }
        handle
    }

    /// The key and value of a pop.
    fn pair(popped: Option<Popped>) -> Option<(String, String)> {
        popped.map(|popped| (popped.key, popped.value))
    }

    async fn popped(handle: tokio::task::JoinHandle<Option<(String, String)>>) -> (String, String) {
        tokio::time::timeout(std::time::Duration::from_secs(1), handle)
            .await
            .expect("BLPOP still blocked")
            .unwrap()
            .unwrap()
    }

    /// The example of the bug: `A` waits on `k`, `B` on `x` and `k`, and a
    /// transaction runs `RPUSH x v; LPOP x; RPUSH k a b`. Once it ends, `k`
    /// holds both elements and `x` none, so `A`, the older, gets `a`, as in
    /// Redis, and `B` does not take it on the strength of `x`.
    #[tokio::test]
    async fn elements_go_to_the_oldest_waiter_once_a_transaction_ends() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let a = blocked_pop(&store, &["k"]).await;
                let b = blocked_pop(&store, &["x", "k"]).await;
                store.rpush("x", &["v"]).unwrap();
                assert_eq!(store.lpop("x", 1).unwrap(), ["v"]);
                store.rpush("k", &["a", "b"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(b).await, ("k".to_owned(), "b".to_owned()));
                assert_eq!(popped(a).await, ("k".to_owned(), "a".to_owned()));
            })
            .await;
    }

    /// Pushes to two keys before any waiter is served, as in a transaction:
    /// the waiter on both keys takes from the first, leaving the second to
    /// the next waiter.
    #[tokio::test]
    async fn a_waiter_served_by_one_key_leaves_the_next_to_others() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let both = blocked_pop(&store, &["k1", "k2"]).await;
                let second = blocked_pop(&store, &["k2"]).await;
                store.rpush("k1", &["a"]).unwrap();
                store.rpush("k2", &["b"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(both).await, ("k1".to_owned(), "a".to_owned()));
                assert_eq!(popped(second).await, ("k2".to_owned(), "b".to_owned()));
            })
            .await;
    }

    /// One push of several elements serves as many waiters.
    #[tokio::test]
    async fn a_push_of_several_elements_serves_as_many_waiters() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let first = blocked_pop(&store, &["k"]).await;
                let second = blocked_pop(&store, &["k"]).await;
                store.rpush("k", &["a", "b"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(first).await, ("k".to_owned(), "a".to_owned()));
                assert_eq!(popped(second).await, ("k".to_owned(), "b".to_owned()));
            })
            .await;
    }

    /// Two pushes of one element serve two waiters, not three, so the
    /// third keeps its place ahead of the fourth.
    #[tokio::test]
    async fn pushes_serve_only_as_many_waiters_as_elements() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let mut waiters = Vec::new();
                for _ in 0..4 {
                    waiters.push(blocked_pop(&store, &["k"]).await);
                }
                store.rpush("k", &["a"]).unwrap();
                store.rpush("k", &["b"]).unwrap();
                store.serve_blocked_lists();
                let mut waiters = waiters.into_iter();
                assert_eq!(popped(waiters.next().unwrap()).await.1, "a");
                assert_eq!(popped(waiters.next().unwrap()).await.1, "b");
                store.rpush("k", &["c"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(waiters.next().unwrap()).await.1, "c");
                let last = waiters.next().unwrap();
                tokio::task::yield_now().await;
                assert!(!last.is_finished());
                last.abort();
            })
            .await;
    }

    /// Keys are served in the order they became ready: a waiter on both
    /// keys takes from the one pushed to first, not the one it named first.
    #[tokio::test]
    async fn keys_are_served_in_the_order_they_became_ready() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let both = blocked_pop(&store, &["k1", "k2"]).await;
                let first = blocked_pop(&store, &["k1"]).await;
                store.rpush("k2", &["b"]).unwrap();
                store.rpush("k1", &["a"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(both).await, ("k2".to_owned(), "b".to_owned()));
                assert_eq!(popped(first).await, ("k1".to_owned(), "a".to_owned()));
            })
            .await;
    }

    /// A key emptied before the waiters are served serves no one, and its
    /// waiters keep their places: here `A`'s key `x` was emptied, so `A`
    /// takes the element of `y` ahead of `B` and `C`.
    #[tokio::test]
    async fn waiters_on_a_key_emptied_before_serving_keep_their_place() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let a = blocked_pop(&store, &["x", "y"]).await;
                let b = blocked_pop(&store, &["y"]).await;
                let c = blocked_pop(&store, &["y"]).await;
                store.rpush("x", &["1"]).unwrap();
                store.rpush("y", &["2"]).unwrap();
                assert_eq!(store.lpop("x", 1).unwrap(), ["1"]);
                store.serve_blocked_lists();
                assert_eq!(popped(a).await, ("y".to_owned(), "2".to_owned()));
                store.rpush("y", &["3"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(b).await, ("y".to_owned(), "3".to_owned()));
                tokio::task::yield_now().await;
                assert!(!c.is_finished());
                c.abort();
            })
            .await;
    }

    /// Elements popped again before the waiters are served leave every
    /// waiter in its place, in the order it first waited.
    #[tokio::test]
    async fn waiters_served_nothing_stay_in_order() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let first = blocked_pop(&store, &["k"]).await;
                let second = blocked_pop(&store, &["k"]).await;
                let third = blocked_pop(&store, &["k"]).await;
                store.rpush("k", &["a", "b"]).unwrap();
                assert_eq!(store.lpop("k", 2).unwrap(), ["a", "b"]);
                store.serve_blocked_lists();
                tokio::task::yield_now().await;
                store.rpush("k", &["c"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(first).await, ("k".to_owned(), "c".to_owned()));
                tokio::task::yield_now().await;
                assert!(!second.is_finished());
                assert!(!third.is_finished());
                second.abort();
                third.abort();
            })
            .await;
    }

    /// A snapshot loaded after a push serves the waiters with what it
    /// loaded, oldest first.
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
                store.rpush("k", &["t"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(b).await, ("k".to_owned(), "t".to_owned()));
                tokio::task::yield_now().await;
                assert!(!c.is_finished());
                c.abort();
            })
            .await;
    }

    /// The pops made for blocked `BLPOP`s are recorded for propagation, and
    /// each waiter learns the offset at the end of its own pop. A pop found
    /// at once is left to the caller.
    #[tokio::test]
    async fn served_pops_are_recorded_for_propagation() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let spawn = |keys: &'static [&'static str]| {
                    let store = Rc::clone(&store);
                    tokio::task::spawn_local(async move {
                        store
                            .blpop(keys, 0.0, || Ok(()), Box::new(|| false))
                            .await
                            .unwrap()
                    })
                };
                let first = spawn(&["x", "k"]);
                let second = spawn(&["k"]);
                tokio::task::yield_now().await;
                store.rpush("k", &["a", "b", "c"]).unwrap();
                assert_eq!(store.take_list_effects().effects, []);
                store.serve_blocked_lists();
                let lists = store.take_list_effects();
                let pop = || ListEffect::Popped("k".into());
                assert_eq!(lists.effects, [pop(), pop()]);
                lists.sent_at(|index| 10 * (index + 1));
                lists.logged_at(5);
                let served = |value: &str, offset| Popped {
                    key: "k".into(),
                    value: value.into(),
                    served: true,
                    sent: Some(offset),
                    logged: Some(5),
                };
                assert_eq!(first.await.unwrap(), Some(served("a", 10)));
                assert_eq!(second.await.unwrap(), Some(served("b", 20)));
                let now = store
                    .blpop(&["x", "k"], 0.0, || Ok(()), Box::new(|| false))
                    .await
                    .unwrap();
                let found = Popped {
                    key: "k".into(),
                    value: "c".into(),
                    served: false,
                    sent: None,
                    logged: None,
                };
                assert_eq!(now, Some(found));
                assert_eq!(store.take_list_effects().effects, []);
            })
            .await;
    }

    /// A waiter past its deadline is not served, as Redis times it out
    /// first: the next waiter gets the element.
    #[tokio::test(start_paused = true)]
    async fn a_waiter_past_its_deadline_is_not_served() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let timed = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        pair(
                            store
                                .blpop(&["k"], 0.01, || Ok(()), Box::new(|| false))
                                .await
                                .unwrap(),
                        )
                    }
                });
                tokio::task::yield_now().await;
                let other = blocked_pop(&store, &["k"]).await;
                // Past the deadline before serving, the waiter not yet run.
                time::advance(Duration::from_millis(20)).await;
                store.rpush("k", &["a"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(other).await, ("k".to_owned(), "a".to_owned()));
                assert_eq!(timed.await.unwrap(), None);
            })
            .await;
    }

    /// A waiter on the same key twice is served once.
    #[tokio::test]
    async fn a_waiter_naming_a_key_twice_is_served_once() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let waiter = blocked_pop(&store, &["k", "k"]).await;
                store.rpush("k", &["a", "b"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(waiter).await, ("k".to_owned(), "a".to_owned()));
                assert_eq!(store.lrange("k", 0, -1).unwrap(), ["b"]);
                assert!(store.list_waiters.borrow().is_empty());
            })
            .await;
    }

    /// A waiter that ends before taking the element served to it, as when
    /// its client is gone, puts it back for the next waiter, and records
    /// both changes for propagation.
    #[tokio::test]
    async fn a_dropped_waiter_passes_its_element_on() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let first = blocked_pop(&store, &["k"]).await;
                let second = blocked_pop(&store, &["k"]).await;
                store.rpush("k", &["a"]).unwrap();
                store.serve_blocked_lists();
                store.take_list_effects();
                first.abort();
                assert!(first.await.unwrap_err().is_cancelled());
                // The waiter served must learn where its pop ends first.
                assert!(!store.only_returns_pending());
                assert_eq!(popped(second).await, ("k".to_owned(), "a".to_owned()));
                assert_eq!(
                    store.take_list_effects().effects,
                    [returned(0, &["a"]), ListEffect::Popped("k".into())]
                );
            })
            .await;
    }

    /// With no other waiter, the element of a dropped waiter goes back to
    /// the head of its list.
    #[tokio::test]
    async fn a_dropped_waiter_returns_its_element_to_the_list() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let waiter = blocked_pop(&store, &["k"]).await;
                store.rpush("k", &["a"]).unwrap();
                store.serve_blocked_lists();
                // Not yet taken, the pop served a waiter.
                assert!(!store.only_returns_pending());
                store.take_list_effects();
                assert!(store.list_effects_taken());
                waiter.abort();
                assert!(waiter.await.unwrap_err().is_cancelled());
                assert_eq!(store.lrange("k", 0, -1).unwrap(), ["a"]);
                assert!(store.only_returns_pending());
                assert!(!store.list_effects_taken());
                assert_eq!(store.take_list_effects().effects, [returned(0, &["a"])]);
                assert!(store.list_effects_taken());
                assert!(store.list_waiters.borrow().is_empty());
            })
            .await;
    }

    /// A dropped waiter puts its element back after changes to other keys,
    /// in this database or another: only its own list changing makes the
    /// pop final. Several waiters served together, one dropped after the
    /// write between the others, still put theirs back in order.
    #[tokio::test]
    async fn a_dropped_waiter_returns_its_element_after_writes_to_other_keys() {
        let store = Store::default();
        let first = pending_pop(&store, &["k"]).await;
        let second = pending_pop(&store, &["k"]).await;
        store.rpush("k", &["a", "b"]).unwrap();
        store.serve_blocked_lists();
        drop(second);
        store.set("other", Arc::from(&b"v"[..]), None);
        store.del(&["absent"]);
        drop(first);
        assert_eq!(store.lrange("k", 0, -1).unwrap(), ["a", "b"]);
    }

    /// A dropped waiter does not put its element back once its key has
    /// changed since the pop: the pop stays final, as in Redis, so a key
    /// cleared or rewritten after it is not revived.
    #[tokio::test]
    async fn a_dropped_waiter_does_not_return_its_element_to_a_changed_key() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                // A list the pop emptied, too: the change cannot be seen on
                // the key, which is gone.
                for pushed in [&["a", "b"][..], &["a"]] {
                    for change in ["push", "del", "flushall"] {
                        let waiter = blocked_pop(&store, &["k"]).await;
                        store.rpush("k", pushed).unwrap();
                        store.serve_blocked_lists();
                        match change {
                            "push" => drop(store.rpush("k", &["c"]).unwrap()),
                            "del" => drop(store.del(&["k"])),
                            _ => store.flush(),
                        }
                        store.take_list_effects();
                        waiter.abort();
                        assert!(waiter.await.unwrap_err().is_cancelled());
                        let mut expected = pushed[1..].to_vec();
                        if change == "push" {
                            expected.push("c");
                        } else {
                            expected.clear();
                        }
                        let what = format!("{pushed:?} {change}");
                        assert_eq!(store.lrange("k", 0, -1).unwrap(), expected, "{what}");
                        assert_eq!(store.take_list_effects().effects, [], "{what}");
                        store.del(&["k"]);
                    }
                }
            })
            .await;
    }

    /// Waiters served by one push and dropped before taking their elements
    /// all put them back: one putting its element back does not stop the
    /// others. They run, and so drop, the last served first, so each
    /// element goes back to the head of the list, and all join one change.
    #[tokio::test]
    async fn waiters_served_together_and_dropped_all_return_their_elements() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let mut waiters = Vec::new();
                for _ in 0..3 {
                    waiters.push(blocked_pop(&store, &["k"]).await);
                }
                store.rpush("k", &["a", "b", "c"]).unwrap();
                store.serve_blocked_lists();
                for waiter in &waiters {
                    waiter.abort();
                }
                for waiter in waiters {
                    assert!(waiter.await.unwrap_err().is_cancelled());
                }
                assert_eq!(store.lrange("k", 0, -1).unwrap(), ["a", "b", "c"]);
                let popped = || ListEffect::Popped("k".into());
                assert_eq!(
                    store.take_list_effects().effects,
                    [popped(), popped(), popped(), returned(0, &["a", "b", "c"])]
                );
            })
            .await;
    }

    /// Apply list changes recorded for propagation to `replica` as the
    /// frames sent for them do: an `LPOP` of the elements replaced, if
    /// any, then an `LPUSH` of the new head, last first.
    fn replay(replica: &Store, effects: &[ListEffect]) {
        replay_with_dels(replica, effects, &[]);
    }

    /// [`replay`], with a `DEL` for each key in `expired` (as
    /// [`ListEffects::expired`] holds them) in its place among `effects`.
    fn replay_with_dels(replica: &Store, effects: &[ListEffect], expired: &[(usize, String)]) {
        let del = |index: usize| {
            for (_, key) in expired.iter().filter(|&&(at, _)| at == index) {
                replica.del(&[key.as_str()]);
            }
        };
        for (index, effect) in effects.iter().enumerate() {
            del(index);
            match effect {
                ListEffect::Popped(key) => drop(replica.lpop(key, 1).unwrap()),
                ListEffect::Returned {
                    key,
                    replaced,
                    head,
                    expiry,
                } => {
                    if *replaced > 0 {
                        // They go back in the same order, among the others.
                        let popped = replica.lpop(key, *replaced).unwrap();
                        let mut rest = head.iter();
                        assert!(popped.iter().all(|p| rest.any(|h| h == p)), "{popped:?}");
                    }
                    let pushed: Vec<&str> = head.iter().rev().map(String::as_str).collect();
                    replica.lpush(key, &pushed).unwrap();
                    if expiry.is_some() {
                        replica
                            .entries
                            .borrow_mut()
                            .get_mut(key.as_str())
                            .unwrap()
                            .expiry = *expiry;
                    }
                }
            }
        }
        del(effects.len());
    }

    /// A `BLPOP` on `keys` that waits forever, polled until it blocks, so
    /// the test decides when it is dropped.
    async fn pending_pop<'a>(
        store: &'a Store,
        keys: &'a [&'a str],
    ) -> Pin<Box<impl Future<Output = Result<Option<Popped>>> + 'a>> {
        let mut pop = Box::pin(store.blpop(keys, 0.0, || Ok(()), Box::new(|| false)));
        assert!(futures::poll!(pop.as_mut()).is_pending());
        pop
    }

    /// Three waiters served from one key and dropped before taking their
    /// elements, in any order, leave the list in the order it was popped
    /// in, and the changes recorded for propagation leave a replica with
    /// the same list. Put back with nothing in between, the elements join
    /// one change, so each is sent once, whatever the order. When the
    /// changes are taken after the first, as when they are propagated, the
    /// next change replaces the elements put back before it that must stay
    /// ahead.
    #[tokio::test]
    async fn dropped_waiters_return_their_elements_in_the_order_popped() {
        let popped = || ListEffect::Popped("k".into());
        let orders = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        for taken_between in [false, true] {
            for order in orders {
                let what = format!("{order:?} {taken_between}");
                let store = Store::default();
                let replica = Store::default();
                let mut waiters = Vec::new();
                for _ in 0..3 {
                    waiters.push(Some(pending_pop(&store, &["k"]).await));
                }
                store.rpush("k", &["a", "b", "c", "d"]).unwrap();
                replica.rpush("k", &["a", "b", "c", "d"]).unwrap();
                store.serve_blocked_lists();
                let mut effects = Vec::new();
                for (i, index) in order.into_iter().enumerate() {
                    drop(waiters[index].take());
                    if taken_between && i == 0 {
                        effects.push(store.take_list_effects().effects);
                    }
                }
                effects.push(store.take_list_effects().effects);
                for effects in &effects {
                    replay(&replica, effects);
                }
                assert_eq!(
                    store.lrange("k", 0, -1).unwrap(),
                    ["a", "b", "c", "d"],
                    "{what}"
                );
                assert_eq!(
                    replica.lrange("k", 0, -1).unwrap(),
                    ["a", "b", "c", "d"],
                    "{what}"
                );
                if !taken_between {
                    assert_eq!(
                        effects,
                        [vec![
                            popped(),
                            popped(),
                            popped(),
                            returned(0, &["a", "b", "c"])
                        ]],
                        "{what}"
                    );
                } else if order == [1, 0, 2] {
                    // `c` goes behind `b`, put back by the change taken.
                    assert_eq!(
                        effects,
                        [
                            vec![popped(), popped(), popped(), returned(0, &["b"])],
                            vec![returned(1, &["a", "b", "c"])],
                        ]
                    );
                }
            }
        }
    }

    /// An element put back into a list with an expiry, which then expires
    /// before the change is propagated, has its `DEL` recorded after the
    /// change: replayed in that order, a replica ends without the key, as
    /// the store does. A `DEL` sent first would leave it a list.
    #[tokio::test]
    async fn a_list_that_expires_after_an_element_goes_back_is_deleted_after() {
        let store = Store::default();
        let replica = Store::default();
        let waiter = pending_pop(&store, &["k"]).await;
        store.rpush("k", &["a", "b"]).unwrap();
        replica.rpush("k", &["a", "b"]).unwrap();
        let expire_at = |store: &Store, at: u64| {
            store.entries.borrow_mut().get_mut("k").unwrap().expiry = NonZeroU64::new(at);
        };
        expire_at(&store, u64::MAX);
        store.serve_blocked_lists();
        replay(&replica, &store.take_list_effects().effects);
        drop(waiter);
        assert_eq!(store.lrange("k", 0, -1).unwrap(), ["a", "b"]);
        // It expires, and a read drops it, before the change is taken.
        expire_at(&store, 1);
        assert_eq!(store.lrange("k", 0, -1).unwrap(), Vec::<String>::new());
        let ListEffects {
            effects, expired, ..
        } = store.take_list_effects();
        assert_eq!(effects, [returned(0, &["a"])]);
        replay_with_dels(&replica, &effects, &expired);
        assert_eq!(replica.lrange("k", 0, -1).unwrap(), Vec::<String>::new());
        assert_eq!(expired, [(1, "k".to_owned())]);
    }

    /// An element put back is served again with its place in the order of
    /// pops, so the elements put back after it still go behind it: with a
    /// later waiter taking one of three elements put back, the other two
    /// stay in order, on the replica too. If that waiter goes too, its
    /// element goes back to its first place.
    #[tokio::test]
    async fn an_element_served_again_keeps_its_place_among_those_put_back() {
        for late_goes in [false, true] {
            let store = Store::default();
            let replica = Store::default();
            let first = pending_pop(&store, &["k"]).await;
            let second = pending_pop(&store, &["k"]).await;
            let third = pending_pop(&store, &["k"]).await;
            store.rpush("k", &["a", "b", "c"]).unwrap();
            replica.rpush("k", &["a", "b", "c"]).unwrap();
            store.serve_blocked_lists();
            // The pops emptied the key: a new waiter blocks.
            let mut late = pending_pop(&store, &["k"]).await;
            drop(second);
            drop(first);
            drop(third);
            let expected: &[&str] = if late_goes {
                // Served `b`, it goes before reading it.
                drop(late);
                &["a", "b", "c"]
            } else {
                let late = pair(late.as_mut().await.unwrap());
                assert_eq!(late, Some(("k".to_owned(), "b".to_owned())));
                &["a", "c"]
            };
            replay(&replica, &store.take_list_effects().effects);
            assert_eq!(store.lrange("k", 0, -1).unwrap(), expected, "{late_goes}");
            assert_eq!(replica.lrange("k", 0, -1).unwrap(), expected, "{late_goes}");
        }
    }

    /// A waiter whose client is known to be gone is not served: the next
    /// waiter gets the element, and nothing is put back.
    #[tokio::test]
    async fn a_waiter_known_to_be_gone_is_not_served() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let gone = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        let popped = store.blpop(&["k"], 0.0, || Ok(()), Box::new(|| true));
                        pair(popped.await.unwrap())
                    }
                });
                tokio::task::yield_now().await;
                let other = blocked_pop(&store, &["k"]).await;
                // Both are queued, the one that is gone first.
                assert_eq!(store.list_waiters.borrow()["k"].len(), 2);
                store.rpush("k", &["a"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(other).await, ("k".to_owned(), "a".to_owned()));
                assert_eq!(
                    store.take_list_effects().effects,
                    [ListEffect::Popped("k".into())]
                );
                assert!(store.list_waiters.borrow().is_empty());
                gone.abort();
                assert!(gone.await.unwrap_err().is_cancelled());
                assert_eq!(store.take_list_effects().effects, []);
            })
            .await;
    }

    /// A dropped waiter puts its element back into a key with an expiry,
    /// keeping that expiry: into the list if it still holds others, and,
    /// if the pop emptied it, into the list created again with the expiry,
    /// which a replica replaying the changes gets too. Once the expiry has
    /// passed, the element is dropped, as the list would have been.
    #[tokio::test]
    async fn a_dropped_waiter_keeps_the_expiry_of_the_key_it_returns_to() {
        let far = NonZeroU64::new(u64::MAX >> 1).unwrap();
        for (pushed, expired, expected) in [
            (&["a"][..], false, &["a"][..]),
            (&["a", "b"], false, &["a", "b"]),
            (&["a"], true, &[]),
        ] {
            let what = format!("{pushed:?} {expired}");
            let store = Store::default();
            let replica = Store::default();
            let waiter = pending_pop(&store, &["k"]).await;
            store.rpush("k", pushed).unwrap();
            replica.rpush("k", pushed).unwrap();
            for store in [&store, &replica] {
                store.entries.borrow_mut().get_mut("k").unwrap().expiry = Some(far);
            }
            store.serve_blocked_lists();
            if expired {
                // It expires once the pop emptied it, before the drop.
                store.set_command_time(far.checked_add(1));
            }
            drop(waiter);
            let effects = store.take_list_effects().effects;
            replay(&replica, &effects);
            if expired {
                // Not created again at all, so nothing goes back.
                assert!(!store.entries.borrow().contains_key("k"), "{what}");
                assert_eq!(effects, [ListEffect::Popped("k".into())], "{what}");
                assert!(!replica.entries.borrow().contains_key("k"), "{what}");
                continue;
            }
            assert_eq!(store.lrange("k", 0, -1).unwrap(), expected, "{what}");
            assert_eq!(expiry_of(&store, "k"), Some(far), "{what}");
            assert_eq!(replica.lrange("k", 0, -1).unwrap(), expected, "{what}");
            assert_eq!(expiry_of(&replica, "k"), Some(far), "{what}");
        }
    }

    /// A list dropped on access because it expired has changed, so the
    /// element popped from it before stays popped: a clock read earlier
    /// when the waiter drops, as after a step back, does not revive it.
    #[tokio::test]
    async fn an_expiry_drop_makes_a_pending_return_final() {
        let at = NonZeroU64::new(u64::MAX >> 1).unwrap();
        let store = Store::default();
        let waiter = pending_pop(&store, &["k"]).await;
        store.rpush("k", &["a", "b"]).unwrap();
        store.entries.borrow_mut().get_mut("k").unwrap().expiry = Some(at);
        store.serve_blocked_lists();
        store.set_command_time(at.checked_add(1));
        assert_eq!(store.lrange("k", 0, -1).unwrap(), Vec::<String>::new());
        store.set_command_time(None);
        drop(waiter);
        assert!(!store.entries.borrow().contains_key("k"));
    }

    /// The same when the list is dropped by another element's return, as
    /// it is served: the next waiter dropped does not revive it.
    #[tokio::test]
    async fn an_expiry_drop_while_returning_makes_other_returns_final() {
        let at = NonZeroU64::new(u64::MAX >> 1).unwrap();
        let store = Store::default();
        let first = pending_pop(&store, &["k"]).await;
        let second = pending_pop(&store, &["k"]).await;
        store.rpush("k", &["a", "b", "c"]).unwrap();
        store.entries.borrow_mut().get_mut("k").unwrap().expiry = Some(at);
        store.serve_blocked_lists();
        store.set_command_time(at.checked_add(1));
        // Putting `a` back finds the list expired, and drops it.
        drop(first);
        assert!(!store.entries.borrow().contains_key("k"));
        store.set_command_time(None);
        drop(second);
        assert!(!store.entries.borrow().contains_key("k"));
    }

    /// Two waiters empty a list with an expiry. The first drops, and its
    /// change creating the list again is taken; then the second drops, and
    /// its element goes behind the first, so its change replaces the whole
    /// list on a replica. Both changes send the expiry, so the replica
    /// keeps it after each.
    #[tokio::test]
    async fn a_change_replacing_a_whole_list_sends_its_expiry() {
        let far = NonZeroU64::new(u64::MAX >> 1).unwrap();
        let store = Store::default();
        let replica = Store::default();
        let first = pending_pop(&store, &["k"]).await;
        let second = pending_pop(&store, &["k"]).await;
        for store in [&store, &replica] {
            store.rpush("k", &["a", "b"]).unwrap();
            store.entries.borrow_mut().get_mut("k").unwrap().expiry = Some(far);
        }
        store.serve_blocked_lists();
        replay(&replica, &store.take_list_effects().effects);
        for (waiter, expected) in [(first, &["a"][..]), (second, &["a", "b"])] {
            drop(waiter);
            replay(&replica, &store.take_list_effects().effects);
            assert_eq!(replica.lrange("k", 0, -1).unwrap(), expected);
            assert_eq!(expiry_of(&replica, "k"), Some(far), "{expected:?}");
        }
        assert_eq!(store.lrange("k", 0, -1).unwrap(), ["a", "b"]);
        assert_eq!(expiry_of(&store, "k"), Some(far));
    }

    /// A key that no longer holds a list serves no one, and the waiter is
    /// served by its other key.
    #[tokio::test]
    async fn a_ready_key_of_another_type_serves_no_one() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let waiter = blocked_pop(&store, &["x", "y"]).await;
                store.rpush("y", &["1"]).unwrap();
                store.set("y", Arc::from(&b"v"[..]), None);
                store.rpush("x", &["2"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(waiter).await, ("x".to_owned(), "2".to_owned()));
            })
            .await;
    }

    /// The element of a dropped waiter is not put back into a key that now
    /// holds another type, nor passed to the next waiter on that key.
    #[tokio::test]
    async fn a_dropped_waiter_does_not_return_its_element_to_a_replaced_key() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let first = blocked_pop(&store, &["k"]).await;
                let second = blocked_pop(&store, &["k"]).await;
                store.rpush("k", &["a"]).unwrap();
                store.serve_blocked_lists();
                store.set("k", Arc::from(&b"v"[..]), None);
                first.abort();
                assert!(first.await.unwrap_err().is_cancelled());
                tokio::task::yield_now().await;
                assert!(!second.is_finished());
                assert_eq!(
                    store.take_list_effects().effects,
                    [ListEffect::Popped("k".into())]
                );
                second.abort();
            })
            .await;
    }

    /// A waiter served before its deadline but run only after it still
    /// takes its element, as Redis replies once it serves a client.
    #[tokio::test(start_paused = true)]
    async fn a_waiter_served_before_its_deadline_takes_its_element() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let waiting = Rc::new(Cell::new(false));
                let timed = tokio::task::spawn_local({
                    let (store, waiting) = (Rc::clone(&store), Rc::clone(&waiting));
                    async move {
                        store
                            .blpop(
                                &["k"],
                                0.05,
                                || {
                                    waiting.set(true);
                                    Ok(())
                                },
                                Box::new(|| false),
                            )
                            .await
                            .map(pair)
                            .unwrap()
                    }
                });
                while !waiting.get() {
                    tokio::task::yield_now().await;
                }
                let other = blocked_pop(&store, &["k"]).await;
                store.rpush("k", &["a"]).unwrap();
                store.serve_blocked_lists();
                // Past the deadline before the waiter runs.
                time::advance(Duration::from_millis(60)).await;
                assert_eq!(timed.await.unwrap(), Some(("k".to_owned(), "a".to_owned())));
                tokio::task::yield_now().await;
                assert!(!other.is_finished());
                other.abort();
            })
            .await;
    }

    /// A wait that times out does not leave its registration behind.
    #[tokio::test]
    async fn timed_out_waits_do_not_pile_up() {
        let store = Store::default();
        for _ in 0..3 {
            assert_eq!(
                store
                    .blpop(&["k"], 0.001, || Ok(()), Box::new(|| false))
                    .await
                    .unwrap(),
                None
            );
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
                XReadLimits::default(),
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
                                XReadLimits::default(),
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

    /// A reader woken by a snapshot that finds nothing after its start
    /// waits again, and a later `XADD` still wakes it.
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
                                &[("s", "5-0")],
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
                tokio::task::yield_now().await;
                assert!(!read.is_finished());
                store
                    .add_stream_entry("s", "6-1", vec![("f".into(), "v".into())])
                    .unwrap();
                let read = tokio::time::timeout(Duration::from_secs(1), read)
                    .await
                    .expect("XREAD still blocked")
                    .unwrap();
                assert_eq!(entry_ids(&read, "s"), ["6-1"]);
            })
            .await;
    }

    /// As Redis serves readers right after a snapshot loads their keys, a
    /// reader gets what the snapshot loaded even if the stream is gone by
    /// the time it runs.
    #[tokio::test]
    async fn a_reader_woken_by_a_snapshot_is_served_what_it_loaded() {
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
                                XReadLimits::default(),
                                || Ok(()),
                            )
                            .await
                            .unwrap()
                    }
                });
                tokio::task::yield_now().await;
                store.load_rdb(&rdb).unwrap();
                store.del(&["s"]);
                let read = tokio::time::timeout(Duration::from_secs(1), read)
                    .await
                    .expect("XREAD still blocked")
                    .unwrap();
                assert_eq!(entry_ids(&read, "s"), ["1-1"]);
            })
            .await;
    }

    #[tokio::test]
    async fn blocked_xread_wakes_once_its_stream_is_created() {
        let store = Rc::new(Store::default());
        let fields = || vec![("f".into(), "v".to_owned())];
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
                // before the leader's `DEL`, runs the read again, which finds
                // the stream hidden and keeps waiting. Its recreation serves
                // the reader.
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
                                XReadLimits::default(),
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
                                XReadLimits::default(),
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
        let fields = || vec![("f".into(), "v".to_owned())];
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
                                XReadLimits::default(),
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
                                XReadLimits::default(),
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

    fn add_entry(store: &Store, key: &str, id: &str) {
        store
            .add_stream_entry(key, id, vec![("f".into(), "v".to_owned())])
            .unwrap();
    }

    /// Make `key` expired, as on a replica the leader's `DEL` is due for.
    fn expire_now(store: &Store, key: &str) {
        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        store.entries.borrow_mut().get_mut(key).unwrap().expiry =
            Entry::new(Value::List(Arc::default()), past).expiry;
    }

    fn set_string(store: &Store, key: &str) {
        store.set(key, Arc::from(&b"v"[..]), None);
    }

    /// Apply one command, or block, from the leader on a replica, as the
    /// follower does, and let the readers it woke run.
    async fn leader_writes(store: &Store, write: impl FnOnce()) {
        store.set_expiry_mode(ExpiryMode::Ignore);
        write();
        store.set_expiry_mode(ExpiryMode::Hide);
        if store.end_leader_command() {
            tokio::task::yield_now().await;
        }
    }

    fn block_xread(
        store: &Rc<Store>,
        keys: &'static [(&'static str, &'static str)],
    ) -> tokio::task::JoinHandle<Result<Vec<(&'static str, StreamValue)>>> {
        let store = Rc::clone(store);
        tokio::task::spawn_local(async move {
            store
                .get_bulk_stream_entries(
                    keys,
                    XReadBlockType::WaitIndefinitely,
                    XReadLimits::default(),
                    || Ok(()),
                )
                .await
        })
    }

    fn assert_wrongtype<T>(read: Result<T>) {
        let Err(err) = read else {
            panic!("the read did not fail");
        };
        assert!(
            matches!(err.downcast_ref(), Some(RedisError::WrongType)),
            "{err}"
        );
    }

    #[tokio::test]
    async fn replica_xread_reruns_for_a_stream_expired_before_its_del() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                store.set_expiry_mode(ExpiryMode::Hide);

                // A replica's reader waits on a stream that expired here
                // but whose `DEL` has not arrived, and on a missing key.
                // The leader sets the other key to a string, then appends
                // to the stream. As in Redis, which looks the stream up as
                // the leader's client, the read runs again and fails.
                add_entry(&store, "s", "1-1");
                expire_now(&store, "s");
                let reader = block_xread(&store, &[("s", "0"), ("str", "0")]);
                tokio::task::yield_now().await;
                leader_writes(&store, || set_string(&store, "str")).await;
                leader_writes(&store, || add_entry(&store, "s", "2-1")).await;
                tokio::task::yield_now().await;
                assert!(reader.is_finished());
                assert_wrongtype(reader.await.unwrap());

                // The same when the leader's `DEL` of the stream arrives in
                // the same batch, before the reader runs: Redis serves the
                // reader after each of the leader's commands.
                add_entry(&store, "b", "1-1");
                expire_now(&store, "b");
                let reader = block_xread(&store, &[("b", "0"), ("bstr", "0")]);
                tokio::task::yield_now().await;
                leader_writes(&store, || set_string(&store, "bstr")).await;
                leader_writes(&store, || add_entry(&store, "b", "2-1")).await;
                leader_writes(&store, || {
                    store.del(&["b"]);
                })
                .await;
                tokio::task::yield_now().await;
                assert!(reader.is_finished());
                assert_wrongtype(reader.await.unwrap());

                // The read runs right after the leader's append, as in
                // Redis, so a key the leader sets to a string later does
                // not fail it, and does not wake it either.
                add_entry(&store, "o", "1-1");
                expire_now(&store, "o");
                let reader = block_xread(&store, &[("o", "0"), ("ostr", "0")]);
                tokio::task::yield_now().await;
                leader_writes(&store, || add_entry(&store, "o", "2-1")).await;
                leader_writes(&store, || set_string(&store, "ostr")).await;
                tokio::task::yield_now().await;
                assert!(!reader.is_finished());
                leader_writes(&store, || {
                    store.del(&["ostr", "o"]);
                    add_entry(&store, "o", "3-1");
                })
                .await;
                let read = reader.await.unwrap().unwrap();
                assert_eq!(entry_ids(&read, "o"), ["3-1"]);

                // A block that appends to the stream and then sets it to a
                // string is checked after its last command, as Redis does
                // after `EXEC`, so it does not serve the reader.
                add_entry(&store, "m", "1-1");
                expire_now(&store, "m");
                let reader = block_xread(&store, &[("m", "0")]);
                tokio::task::yield_now().await;
                leader_writes(&store, || {
                    add_entry(&store, "m", "2-1");
                    set_string(&store, "m");
                })
                .await;
                tokio::task::yield_now().await;
                assert!(!reader.is_finished());
                reader.abort();
                let _ = reader.await;

                // With every key a stream, the read finds the expired
                // stream missing, and keeps waiting until the leader's
                // `DEL` and a new entry.
                add_entry(&store, "t", "1-1");
                expire_now(&store, "t");
                let reader = block_xread(&store, &[("t", "0")]);
                tokio::task::yield_now().await;
                leader_writes(&store, || add_entry(&store, "t", "2-1")).await;
                tokio::task::yield_now().await;
                assert!(!reader.is_finished());
                leader_writes(&store, || {
                    store.del(&["t"]);
                    add_entry(&store, "t", "3-1");
                })
                .await;
                let read = reader.await.unwrap().unwrap();
                assert_eq!(entry_ids(&read, "t"), ["3-1"]);

                tokio::task::yield_now().await;
                assert!(store.stream_waiters.borrow().is_empty());
                assert!(store.leader_signalled.borrow().is_empty());
            })
            .await;
    }

    #[tokio::test]
    async fn replica_snapshot_load_hides_an_expired_stream_from_xread() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                store.set_expiry_mode(ExpiryMode::Hide);

                // A snapshot the replica loads signals the key as clients
                // see it, so a stream in it that has expired does not
                // serve the reader, as in Redis.
                let snapshot = Store::default();
                add_entry(&snapshot, "u", "1-1");
                expire_now(&snapshot, "u");
                set_string(&snapshot, "ustr");
                let rdb = snapshot
                    .snapshot()
                    .into_rdb(&AtomicBool::new(false))
                    .unwrap();
                let reader = block_xread(&store, &[("u", "0"), ("ustr", "0")]);
                tokio::task::yield_now().await;
                store.load_rdb(&rdb).unwrap();
                tokio::task::yield_now().await;
                assert!(!reader.is_finished());

                // After the reader ran again and kept waiting, the
                // leader's append looks the stream up as the leader's
                // client.
                leader_writes(&store, || add_entry(&store, "u", "2-1")).await;
                tokio::task::yield_now().await;
                assert!(reader.is_finished());
                assert_wrongtype(reader.await.unwrap());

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
    fn a_failed_zadd_changes_nothing() {
        let store = Store::default();
        store
            .zadd("z", &[(1.0, "a"), (f64::INFINITY, "b")])
            .unwrap();
        let incr = ZAddRules {
            incr: true,
            ..ZAddRules::default()
        };
        let err = store
            .zadd_with("z", &[(1.0, "a"), (f64::NEG_INFINITY, "b")], incr)
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "ERR INCR option supports a single increment-element pair"
        );
        let err = store
            .zadd_with("z", &[(f64::NEG_INFINITY, "b")], incr)
            .unwrap_err();
        assert_eq!(err.to_string(), "ERR resulting score is not a number (NaN)");
        // A NaN given as a score is refused before the members before it
        // are added.
        let err = store.zadd("z", &[(2.0, "a"), (f64::NAN, "b")]).unwrap_err();
        assert_eq!(err.to_string(), "ERR resulting score is not a number (NaN)");
        assert_eq!(store.zscore("z", "a").unwrap(), Some(1.0));
        assert_eq!(store.zscore("z", "b").unwrap(), Some(f64::INFINITY));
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

    fn expiry_of(store: &Store, key: &str) -> Option<NonZeroU64> {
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
    fn a_stream_moved_or_copied_is_visited_by_the_idmp_cron() {
        let store = Store::default();
        idmp_xadd(&store, "s", XAddId::Auto, "i");
        store.idmp_keys.borrow_mut().clear();
        assert!(store.rename("s", "t", false).unwrap());
        assert!(store.copy("t", &store, "u", false));
        let tracked: HashSet<String> = store
            .idmp_keys
            .borrow()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(tracked, HashSet::from(["t".to_owned(), "u".to_owned()]));
        store.expire_idmp(idmp::now_ms() + idmp::DEFAULT_DURATION * 1000 + 1000);
        assert_eq!(idmp_counts(&store, "t"), Some((0, 0)));
        assert_eq!(idmp_counts(&store, "u"), Some((0, 0)));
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

    /// Serving a blocked `XREAD` reads each of its keys as an access, as
    /// the read Redis runs for it does, though it leaves expired keys.
    #[tokio::test]
    async fn serving_a_blocked_xread_counts_as_an_access_to_its_keys() {
        let store = Rc::new(Store::default());
        store.shared.lru_clock.set(100);
        store
            .add_stream_entry("t", "1-1", vec![("f".into(), "v".into())])
            .unwrap();
        tokio::task::LocalSet::new()
            .run_until(async {
                let read = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[("s", "0"), ("t", "5-0")],
                                XReadBlockType::WaitIndefinitely,
                                XReadLimits::default(),
                                || Ok(()),
                            )
                            .await
                            .unwrap()
                    }
                });
                tokio::task::yield_now().await;
                store.entries.borrow()["t"].touch(95);
                assert_eq!(store.object_idletime("t"), Some(5));
                store
                    .add_stream_entry("s", "1-1", vec![("f".into(), "v".into())])
                    .unwrap();
                store.serve_blocked_lists();
                assert_eq!(store.object_idletime("t"), Some(0));
                let read = read.await.unwrap();
                assert_eq!(entry_ids(&read, "s"), ["1-1"]);
            })
            .await;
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
                let fields = vec![("field".into(), "value".to_owned())];
                store.add_stream_entry("s", id, fields).unwrap();
            }
        });
        time("XRANGE of 100 entries", N / 10, || {
            for _ in 0..N / 10 {
                store
                    .get_range_stream_entries("s", "-", "100-1", false)
                    .unwrap();
            }
        });
        time("XRANGE of 100 entries from the middle", N / 10, || {
            for _ in 0..N / 10 {
                store
                    .get_range_stream_entries("s", "500000", "500099-1", false)
                    .unwrap();
            }
        });
        time("XRANGE of the last entry", N, || {
            for _ in 0..N {
                store
                    .get_range_stream_entries("s", "1000000", "+", false)
                    .unwrap();
            }
        });
    }
}
