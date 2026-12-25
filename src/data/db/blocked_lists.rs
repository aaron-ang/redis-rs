//! Clients blocked in `BLPOP`: their queues on the keys they wait on,
//! serving them the elements pushed once a command has run, putting back
//! an element whose waiter ended before taking it, and the list changes
//! that serving makes for the caller to propagate.

use std::{cell::Cell, collections::VecDeque, num::NonZeroU64, rc::Rc};

use anyhow::Result;
use tokio::{
    sync::mpsc,
    time::{self, Duration, Instant},
};

use crate::data::list::{Element, ListRecord};

use super::{Key, Store, Value};
use crate::data::notify::Classes;
use crate::data::store_access::Event;

/// What putting a popped element back reports, as the `LPUSH` it reaches
/// replicas and the AOF as.
const PUT_BACK: Event = (Classes::LIST, "lpush");

/// Blocked `BLPOP`s on one key, by the ID of each, oldest first.
pub(super) type ListWaiters = VecDeque<Rc<ListWaiter>>;

/// A change to a list made for a blocked `BLPOP`, which the caller
/// propagates (see [`Store::take_list_effects`]).
#[derive(Debug, PartialEq, Eq)]
pub enum ListEffect {
    /// An element popped from the head of `key` for a blocked `BLPOP`: an
    /// `LPOP key`.
    Popped(Key),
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
        key: Key,
        replaced: usize,
        head: VecDeque<Element>,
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
    pub expired: Vec<(usize, Key)>,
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
    pub key: Key,
    pub value: Element,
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

    /// The waiter's command is refused as it would run again, as Redis
    /// refuses the write of a woken `BLPOP` on a replica turned read only
    /// (see [`Store::refuse_blocked_lists`]): its wait is to end with that
    /// error.
    fn refuse(&self) {}
}

impl<F: Fn() -> bool> BlockedClient for F {
    fn gone(&self) -> bool {
        self()
    }
}

/// One blocked `BLPOP`, queued on every key it waits on. An element popped
/// for it is sent with its key, after which it is in no queue.
pub(super) struct ListWaiter {
    id: u64,
    keys: Vec<Key>,
    /// When it times out: past it, the waiter is not served.
    deadline: Option<Instant>,
    /// Its client: one known to be gone is not served, as Redis never
    /// serves a client it has freed.
    client: Box<dyn BlockedClient>,
    tx: mpsc::Sender<(Key, Element)>,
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
    key: Key,
    /// That key's expiry, for the list if the pop emptied it.
    expiry: Option<NonZeroU64>,
    /// The store's [`Store::changes`] count at the end of the serve.
    changes: u64,
    /// Where its element stands in the order of the pops from its key
    /// (see [`Store::returned`]).
    pop: u64,
}

/// A list with elements popped for `BLPOP`s whose waiters have not yet
/// taken them, any of which may yet go back.
#[derive(Default)]
pub(super) struct InFlight {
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
    rx: mpsc::Receiver<(Key, Element)>,
}

impl<'a> ListWait<'a> {
    /// Queue a new waiter at the back of every key in `keys`.
    fn register(
        store: &'a Store,
        keys: &[&[u8]],
        deadline: Option<Instant>,
        client: Box<dyn BlockedClient>,
    ) -> Self {
        let id = store.next_list_wait.get();
        store.next_list_wait.set(id + 1);
        let (tx, rx) = mpsc::channel(1);
        let waiter = Rc::new(ListWaiter {
            id,
            keys: keys.iter().map(|&key| Key::from(key)).collect(),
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
                .entry(Key::from(key))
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

impl Store {
    /// Mark `key` as ready for the `BLPOP`s waiting on it, if any, to be
    /// served by [`Store::serve_blocked_lists`].
    pub(in crate::data) fn mark_list_ready(&self, key: &[u8]) {
        if !self.list_waiters.borrow().contains_key(key) {
            return;
        }
        if self.ready_set.borrow_mut().insert(Key::from(key)) {
            self.ready_lists.borrow_mut().push(Key::from(key));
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

    /// Refuse, rather than serve, the `BLPOP`s blocked on keys pushed to
    /// since the last call, as a replica turned read only does: Redis runs
    /// a woken `BLPOP` again, which its replica refuses as a write. Each
    /// waiter on a ready key that holds a list, expired or not, is told so
    /// (see [`BlockedClient::refuse`]), unless it is past its deadline or
    /// its client is gone, as for [`Store::serve_list`]. A key counts
    /// even if it has expired, as Redis finds it for its master client,
    /// whose command made it ready. The elements stay.
    pub fn refuse_blocked_lists(&self) {
        let ready = std::mem::take(&mut *self.ready_lists.borrow_mut());
        self.ready_set.borrow_mut().clear();
        for key in ready {
            let holds_list = self
                .entries
                .borrow()
                .get(&key)
                .is_some_and(|entry| matches!(entry.value, Value::List(_)));
            if !holds_list {
                continue;
            }
            let waiters: Vec<_> = self
                .list_waiters
                .borrow()
                .get(&key)
                .map_or_else(Vec::new, |queue| queue.iter().cloned().collect());
            for waiter in waiters {
                let late = waiter
                    .deadline
                    .is_some_and(|deadline| deadline <= Instant::now());
                if !late && !waiter.client.gone() {
                    waiter.client.refuse();
                }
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
    fn serve_list(&self, key: &[u8]) {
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
            lists.effects.push(ListEffect::Popped(Key::from(key)));
            lists.served.push((index, Rc::clone(&waiter)));
            drop(lists);
            self.in_flight
                .borrow_mut()
                .entry(Key::from(key))
                .or_default()
                .held += 1;
            // Taken at the pop: a later pop may find the list expired and
            // drop it, which makes this one final too.
            served.push((waiter, value, expiry, pop, self.changes.get()));
        }
        for (waiter, value, expiry, pop, changes) in served.into_iter().rev() {
            let served = Served {
                key: Key::from(key),
                expiry,
                changes,
                pop,
            };
            // A wait that ended without removing itself: the element goes
            // back as if its waiter had dropped.
            if let Err(err) = waiter.tx.try_send((Key::from(key), value)) {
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
    fn release_in_flight(&self, key: &[u8]) {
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
    pub(super) fn list_changed(&self, key: &[u8]) {
        if !self.serving.get() {
            self.list_replaced(key);
        }
    }

    /// [`Store::list_changed`], even while serving: the elements popped
    /// from `key` before stay popped.
    pub(in crate::data) fn list_replaced(&self, key: &[u8]) {
        if let Some(list) = self.in_flight.borrow_mut().get_mut(key) {
            list.changed_at = self.changes.get();
            list.runs.clear();
        }
    }

    /// [`Store::list_changed`] for every list, as when the keyspace is
    /// flushed or swapped.
    pub(super) fn all_lists_changed(&self) {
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
    fn take_returned(&self, key: &[u8]) -> u64 {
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
    fn return_list_element(&self, value: Element, served: &Served) {
        // TODO(#12): Redis never serves a waiter that hung up, so it propagates and publishes
        // nothing. Here the pop and this put-back both reach replicas and the AOF (an `LPOP`, later
        // an `LPUSH`, or a `MULTI` that also replaces elements and resets the expiry) and fire
        // keyspace events. Replicas also publish different events from that stream than the leader
        // does (one `lpush` for several put-backs; extra `lpop` and `expire` in the `MULTI` form).
        let key = served.key.as_bytes();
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
                    let mut entries = self.entries.borrow_mut();
                    if let Some(entry) = entries.get_mut(key) {
                        entry.expiry = served.expiry;
                        // Indexed for the active expire cycle.
                        if served.expiry.is_some() {
                            entries.note_expiry(key);
                        }
                    }
                    drop(entries);
                    recreated = true;
                }
                pushed.then(Vec::new)
            } else {
                // The list holds those elements: nothing changed since.
                let put_back = |list: &mut ListRecord| {
                    let ahead: Vec<Element> = (0..at).map_while(|_| list.pop_front()).collect();
                    debug_assert_eq!(ahead.len(), at, "the list holds the run");
                    // Never so, but if it were, the change would not match.
                    let copies = (ahead.len() == at).then(|| ahead[from..].to_vec());
                    // The pops may have made it a listpack again.
                    let back = copies.as_ref().map(|_| &value[..]);
                    list.before_push(
                        back.into_iter()
                            .chain(ahead.iter().map(|element| &element[..])),
                    );
                    if copies.is_some() {
                        list.push_front(value.clone());
                    }
                    for element in ahead.into_iter().rev() {
                        list.push_front(element);
                    }
                    Ok((copies, true))
                };
                self.with_value_get_mut(key, Some(PUT_BACK), put_back)
                    .ok()
                    .flatten()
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
                    key: Key::from(key),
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
    fn open_return(&self, key: &[u8]) -> Option<usize> {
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

    /// Push `value` at the head of the list at `key`, unless the key holds
    /// another type, or is absent and `create` is false. Returns whether it
    /// did.
    fn push_front(&self, key: &[u8], value: Element, create: bool) -> bool {
        let push = |list: &mut ListRecord| {
            list.before_push([&value[..]]);
            list.push_front(value);
            Ok((true, true))
        };
        let pushed = if create {
            self.with_value_mut(key, Some(PUT_BACK), push)
        } else {
            self.with_value_get_mut(key, Some(PUT_BACK), push)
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
    ///
    /// [`Shared::pending`]: super::Shared::pending
    pub(in crate::data) fn take_pending(&self) -> (ListEffects, bool) {
        let effects = self.take_list_effects();
        let pending = !self.ready_lists.borrow().is_empty()
            || !self.ready_streams.borrow().is_empty()
            || !self.leader_signalled.borrow().is_empty();
        self.listed.set(pending);
        (effects, pending)
    }

    /// Whether the list changes not yet taken served a blocked `BLPOP`, and
    /// whether they put elements back (see [`Store::only_returns_pending`]).
    pub(in crate::data) fn pending_serves_and_returns(&self) -> (bool, bool) {
        let lists = self.list_effects.borrow();
        let returned = lists
            .effects
            .iter()
            .any(|effect| matches!(effect, ListEffect::Returned { .. }));
        (!lists.served.is_empty(), returned)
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
        keys: &[&[u8]],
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
    fn pop_first(&self, keys: &[&[u8]]) -> Result<Option<(Key, Element)>> {
        for &key in keys {
            let popped = self.with_value_get_mut(
                key,
                Some((Classes::LIST, "lpop")),
                |list: &mut ListRecord| {
                    let popped = list.pop_front();
                    let changed = popped.is_some();
                    Ok((popped, changed))
                },
            )?;
            if let Some(val) = popped {
                self.dirtied(1);
                return Ok(Some((Key::from(key), val)));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{atomic::AtomicBool, Arc},
        time::SystemTime,
    };

    use super::super::tests;
    use super::*;
    use crate::data::list;

    /// A change putting `head` back at the head of `k` in place of its
    /// first `replaced` elements.
    fn returned(replaced: usize, head: &[&str]) -> ListEffect {
        ListEffect::Returned {
            key: "k".into(),
            replaced,
            head: head
                .iter()
                .map(|&element| Element::from(element.as_bytes()))
                .collect(),
            expiry: None,
        }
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
                                &[b"k"],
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
                store.rpush(b"k", &["v"]).unwrap();
                let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
                store.set(b"k", Arc::from(&b"v"[..]), past);
                store.serve_blocked_lists();
                assert_eq!(tests::expired_keys(&store), ["k"]);
                tokio::task::yield_now().await;
                assert!(!blocked.is_finished());
                assert_eq!(waits.get(), 1);
                blocked.abort();
            })
            .await;
    }

    /// Start a `BLPOP` on `keys` that waits forever, and return once it
    /// has registered and blocked.
    async fn blocked_pop(
        store: &Rc<Store>,
        keys: &'static [&'static [u8]],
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
                    .map(tests::pair)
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

    /// The example of the bug: `A` waits on `k`, `B` on `x` and `k`, and a
    /// transaction runs `RPUSH x v; LPOP x; RPUSH k a b`. Once it ends, `k`
    /// holds both elements and `x` none, so `A`, the older, gets `a`, as in
    /// Redis, and `B` does not take it on the strength of `x`.
    #[tokio::test]
    async fn elements_go_to_the_oldest_waiter_once_a_transaction_ends() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let a = blocked_pop(&store, &[b"k"]).await;
                let b = blocked_pop(&store, &[b"x", b"k"]).await;
                store.rpush(b"x", &["v"]).unwrap();
                assert_eq!(list::strings(store.lpop(b"x", 1).unwrap()), ["v"]);
                store.rpush(b"k", &["a", "b"]).unwrap();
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
                let both = blocked_pop(&store, &[b"k1", b"k2"]).await;
                let second = blocked_pop(&store, &[b"k2"]).await;
                store.rpush(b"k1", &["a"]).unwrap();
                store.rpush(b"k2", &["b"]).unwrap();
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
                let first = blocked_pop(&store, &[b"k"]).await;
                let second = blocked_pop(&store, &[b"k"]).await;
                store.rpush(b"k", &["a", "b"]).unwrap();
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
                    waiters.push(blocked_pop(&store, &[b"k"]).await);
                }
                store.rpush(b"k", &["a"]).unwrap();
                store.rpush(b"k", &["b"]).unwrap();
                store.serve_blocked_lists();
                let mut waiters = waiters.into_iter();
                assert_eq!(popped(waiters.next().unwrap()).await.1, "a");
                assert_eq!(popped(waiters.next().unwrap()).await.1, "b");
                store.rpush(b"k", &["c"]).unwrap();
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
                let both = blocked_pop(&store, &[b"k1", b"k2"]).await;
                let first = blocked_pop(&store, &[b"k1"]).await;
                store.rpush(b"k2", &["b"]).unwrap();
                store.rpush(b"k1", &["a"]).unwrap();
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
                let a = blocked_pop(&store, &[b"x", b"y"]).await;
                let b = blocked_pop(&store, &[b"y"]).await;
                let c = blocked_pop(&store, &[b"y"]).await;
                store.rpush(b"x", &["1"]).unwrap();
                store.rpush(b"y", &["2"]).unwrap();
                assert_eq!(list::strings(store.lpop(b"x", 1).unwrap()), ["1"]);
                store.serve_blocked_lists();
                assert_eq!(popped(a).await, ("y".to_owned(), "2".to_owned()));
                store.rpush(b"y", &["3"]).unwrap();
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
                let first = blocked_pop(&store, &[b"k"]).await;
                let second = blocked_pop(&store, &[b"k"]).await;
                let third = blocked_pop(&store, &[b"k"]).await;
                store.rpush(b"k", &["a", "b"]).unwrap();
                assert_eq!(list::strings(store.lpop(b"k", 2).unwrap()), ["a", "b"]);
                store.serve_blocked_lists();
                tokio::task::yield_now().await;
                store.rpush(b"k", &["c"]).unwrap();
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
        leader.rpush(b"k", &["s"]).unwrap();
        let rdb = leader.snapshot().into_rdb(&AtomicBool::new(false)).unwrap();
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let a = blocked_pop(&store, &[b"k"]).await;
                let b = blocked_pop(&store, &[b"k"]).await;
                let c = blocked_pop(&store, &[b"k"]).await;
                store.rpush(b"k", &["p"]).unwrap();
                store.load_rdb(&rdb).unwrap();
                assert_eq!(popped(a).await, ("k".to_owned(), "s".to_owned()));
                store.rpush(b"k", &["t"]).unwrap();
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
                let spawn = |keys: &'static [&'static [u8]]| {
                    let store = Rc::clone(&store);
                    tokio::task::spawn_local(async move {
                        store
                            .blpop(keys, 0.0, || Ok(()), Box::new(|| false))
                            .await
                            .unwrap()
                    })
                };
                let first = spawn(&[b"x", b"k"]);
                let second = spawn(&[b"k"]);
                tokio::task::yield_now().await;
                store.rpush(b"k", &["a", "b", "c"]).unwrap();
                assert_eq!(store.take_list_effects().effects, []);
                store.serve_blocked_lists();
                let lists = store.take_list_effects();
                let pop = || ListEffect::Popped("k".into());
                assert_eq!(lists.effects, [pop(), pop()]);
                lists.sent_at(|index| 10 * (index + 1));
                lists.logged_at(5);
                let served = |value: &str, offset| Popped {
                    key: "k".into(),
                    value: Element::from(value.as_bytes()),
                    served: true,
                    sent: Some(offset),
                    logged: Some(5),
                };
                assert_eq!(first.await.unwrap(), Some(served("a", 10)));
                assert_eq!(second.await.unwrap(), Some(served("b", 20)));
                let now = store
                    .blpop(&[b"x", b"k"], 0.0, || Ok(()), Box::new(|| false))
                    .await
                    .unwrap();
                let found = Popped {
                    key: "k".into(),
                    value: Element::from(&b"c"[..]),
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
                        tests::pair(
                            store
                                .blpop(&[b"k"], 0.01, || Ok(()), Box::new(|| false))
                                .await
                                .unwrap(),
                        )
                    }
                });
                tokio::task::yield_now().await;
                let other = blocked_pop(&store, &[b"k"]).await;
                // Past the deadline before serving, the waiter not yet run.
                time::advance(Duration::from_millis(20)).await;
                store.rpush(b"k", &["a"]).unwrap();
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
                let waiter = blocked_pop(&store, &[b"k", b"k"]).await;
                store.rpush(b"k", &["a", "b"]).unwrap();
                store.serve_blocked_lists();
                assert_eq!(popped(waiter).await, ("k".to_owned(), "a".to_owned()));
                assert_eq!(list::strings(store.lrange(b"k", 0, -1).unwrap()), ["b"]);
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
                let first = blocked_pop(&store, &[b"k"]).await;
                let second = blocked_pop(&store, &[b"k"]).await;
                store.rpush(b"k", &["a"]).unwrap();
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
                let waiter = blocked_pop(&store, &[b"k"]).await;
                store.rpush(b"k", &["a"]).unwrap();
                store.serve_blocked_lists();
                // Not yet taken, the pop served a waiter.
                assert!(!store.only_returns_pending());
                store.take_list_effects();
                assert!(store.list_effects_taken());
                waiter.abort();
                assert!(waiter.await.unwrap_err().is_cancelled());
                assert_eq!(list::strings(store.lrange(b"k", 0, -1).unwrap()), ["a"]);
                assert!(store.only_returns_pending());
                assert!(!store.list_effects_taken());
                assert_eq!(store.take_list_effects().effects, [returned(0, &["a"])]);
                assert!(store.list_effects_taken());
                assert!(store.list_waiters.borrow().is_empty());
            })
            .await;
    }

    /// An element put back keeps its bytes, which may be any, in the list
    /// and in the change sent for it.
    #[tokio::test]
    async fn a_dropped_waiter_returns_an_element_of_any_bytes() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let waiter = blocked_pop(&store, &[b"k"]).await;
                store.rpush(b"k", &[b"\xff\x00"]).unwrap();
                store.serve_blocked_lists();
                store.take_list_effects();
                waiter.abort();
                assert!(waiter.await.unwrap_err().is_cancelled());
                let list = store.lrange(b"k", 0, -1).unwrap();
                assert_eq!(list.len(), 1);
                assert_eq!(&*list[0], b"\xff\x00");
                let ListEffect::Returned { head, .. } = &store.take_list_effects().effects[0]
                else {
                    panic!("no element went back");
                };
                assert_eq!(head.len(), 1);
                assert_eq!(&*head[0], b"\xff\x00");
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
        let first = tests::pending_pop(&store, &[b"k"]).await;
        let second = tests::pending_pop(&store, &[b"k"]).await;
        store.rpush(b"k", &["a", "b"]).unwrap();
        store.serve_blocked_lists();
        drop(second);
        store.set(b"other", Arc::from(&b"v"[..]), None);
        store.del(&[b"absent"]);
        drop(first);
        assert_eq!(
            list::strings(store.lrange(b"k", 0, -1).unwrap()),
            ["a", "b"]
        );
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
                        let waiter = blocked_pop(&store, &[b"k"]).await;
                        store.rpush(b"k", pushed).unwrap();
                        store.serve_blocked_lists();
                        match change {
                            "push" => drop(store.rpush(b"k", &["c"]).unwrap()),
                            "del" => drop(store.del(&[b"k"])),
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
                        assert_eq!(
                            list::strings(store.lrange(b"k", 0, -1).unwrap()),
                            expected,
                            "{what}"
                        );
                        assert_eq!(store.take_list_effects().effects, [], "{what}");
                        store.del(&[b"k"]);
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
                    waiters.push(blocked_pop(&store, &[b"k"]).await);
                }
                store.rpush(b"k", &["a", "b", "c"]).unwrap();
                store.serve_blocked_lists();
                for waiter in &waiters {
                    waiter.abort();
                }
                for waiter in waiters {
                    assert!(waiter.await.unwrap_err().is_cancelled());
                }
                assert_eq!(
                    list::strings(store.lrange(b"k", 0, -1).unwrap()),
                    ["a", "b", "c"]
                );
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
    fn replay_with_dels(replica: &Store, effects: &[ListEffect], expired: &[(usize, Key)]) {
        let del = |index: usize| {
            for (_, key) in expired.iter().filter(|&&(at, _)| at == index) {
                replica.del(&[key.as_bytes()]);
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
                    let pushed: Vec<&[u8]> =
                        head.iter().rev().map(|element| &element[..]).collect();
                    replica.lpush(key, &pushed).unwrap();
                    if expiry.is_some() {
                        replica
                            .entries
                            .borrow_mut()
                            .get_mut(key.as_bytes())
                            .unwrap()
                            .expiry = *expiry;
                    }
                }
            }
        }
        del(effects.len());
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
                    waiters.push(Some(tests::pending_pop(&store, &[b"k"]).await));
                }
                store.rpush(b"k", &["a", "b", "c", "d"]).unwrap();
                replica.rpush(b"k", &["a", "b", "c", "d"]).unwrap();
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
                    list::strings(store.lrange(b"k", 0, -1).unwrap()),
                    ["a", "b", "c", "d"],
                    "{what}"
                );
                assert_eq!(
                    list::strings(replica.lrange(b"k", 0, -1).unwrap()),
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
        let waiter = tests::pending_pop(&store, &[b"k"]).await;
        store.rpush(b"k", &["a", "b"]).unwrap();
        replica.rpush(b"k", &["a", "b"]).unwrap();
        let expire_at = |store: &Store, at: u64| {
            store.entries.borrow_mut().get_mut(b"k").unwrap().expiry = NonZeroU64::new(at);
        };
        expire_at(&store, u64::MAX);
        store.serve_blocked_lists();
        replay(&replica, &store.take_list_effects().effects);
        drop(waiter);
        assert_eq!(
            list::strings(store.lrange(b"k", 0, -1).unwrap()),
            ["a", "b"]
        );
        // It expires, and a read drops it, before the change is taken.
        expire_at(&store, 1);
        assert_eq!(
            list::strings(store.lrange(b"k", 0, -1).unwrap()),
            Vec::<String>::new()
        );
        let ListEffects {
            effects, expired, ..
        } = store.take_list_effects();
        assert_eq!(effects, [returned(0, &["a"])]);
        replay_with_dels(&replica, &effects, &expired);
        assert_eq!(
            list::strings(replica.lrange(b"k", 0, -1).unwrap()),
            Vec::<String>::new()
        );
        assert_eq!(expired, [(1, Key::from("k"))]);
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
            let first = tests::pending_pop(&store, &[b"k"]).await;
            let second = tests::pending_pop(&store, &[b"k"]).await;
            let third = tests::pending_pop(&store, &[b"k"]).await;
            store.rpush(b"k", &["a", "b", "c"]).unwrap();
            replica.rpush(b"k", &["a", "b", "c"]).unwrap();
            store.serve_blocked_lists();
            // The pops emptied the key: a new waiter blocks.
            let mut late = tests::pending_pop(&store, &[b"k"]).await;
            drop(second);
            drop(first);
            drop(third);
            let expected: &[&str] = if late_goes {
                // Served `b`, it goes before reading it.
                drop(late);
                &["a", "b", "c"]
            } else {
                let late = tests::pair(late.as_mut().await.unwrap());
                assert_eq!(late, Some(("k".to_owned(), "b".to_owned())));
                &["a", "c"]
            };
            replay(&replica, &store.take_list_effects().effects);
            assert_eq!(
                list::strings(store.lrange(b"k", 0, -1).unwrap()),
                expected,
                "{late_goes}"
            );
            assert_eq!(
                list::strings(replica.lrange(b"k", 0, -1).unwrap()),
                expected,
                "{late_goes}"
            );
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
                        let popped = store.blpop(&[b"k"], 0.0, || Ok(()), Box::new(|| true));
                        tests::pair(popped.await.unwrap())
                    }
                });
                tokio::task::yield_now().await;
                let other = blocked_pop(&store, &[b"k"]).await;
                // Both are queued, the one that is gone first.
                assert_eq!(store.list_waiters.borrow()[&b"k"[..]].len(), 2);
                store.rpush(b"k", &["a"]).unwrap();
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
            let waiter = tests::pending_pop(&store, &[b"k"]).await;
            store.rpush(b"k", pushed).unwrap();
            replica.rpush(b"k", pushed).unwrap();
            for store in [&store, &replica] {
                let mut entries = store.entries.borrow_mut();
                entries.get_mut(b"k").unwrap().expiry = Some(far);
                entries.note_expiry(b"k");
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
                assert!(!store.entries.borrow().contains_key(&b"k"[..]), "{what}");
                assert_eq!(effects, [ListEffect::Popped("k".into())], "{what}");
                assert!(!replica.entries.borrow().contains_key(&b"k"[..]), "{what}");
                continue;
            }
            assert_eq!(
                list::strings(store.lrange(b"k", 0, -1).unwrap()),
                expected,
                "{what}"
            );
            assert_eq!(tests::expiry_of(&store, b"k"), Some(far), "{what}");
            // Indexed again for the active expire cycle once created again.
            assert_eq!(store.volatile_count(), 1, "{what}");
            assert_eq!(
                list::strings(replica.lrange(b"k", 0, -1).unwrap()),
                expected,
                "{what}"
            );
            assert_eq!(tests::expiry_of(&replica, b"k"), Some(far), "{what}");
        }
    }

    /// A list dropped on access because it expired has changed, so the
    /// element popped from it before stays popped: a clock read earlier
    /// when the waiter drops, as after a step back, does not revive it.
    #[tokio::test]
    async fn an_expiry_drop_makes_a_pending_return_final() {
        let at = NonZeroU64::new(u64::MAX >> 1).unwrap();
        let store = Store::default();
        let waiter = tests::pending_pop(&store, &[b"k"]).await;
        store.rpush(b"k", &["a", "b"]).unwrap();
        store.entries.borrow_mut().get_mut(b"k").unwrap().expiry = Some(at);
        store.serve_blocked_lists();
        store.set_command_time(at.checked_add(1));
        assert_eq!(
            list::strings(store.lrange(b"k", 0, -1).unwrap()),
            Vec::<String>::new()
        );
        store.set_command_time(None);
        drop(waiter);
        assert!(!store.entries.borrow().contains_key(&b"k"[..]));
    }

    /// The same when the list is dropped by another element's return, as
    /// it is served: the next waiter dropped does not revive it.
    #[tokio::test]
    async fn an_expiry_drop_while_returning_makes_other_returns_final() {
        let at = NonZeroU64::new(u64::MAX >> 1).unwrap();
        let store = Store::default();
        let first = tests::pending_pop(&store, &[b"k"]).await;
        let second = tests::pending_pop(&store, &[b"k"]).await;
        store.rpush(b"k", &["a", "b", "c"]).unwrap();
        store.entries.borrow_mut().get_mut(b"k").unwrap().expiry = Some(at);
        store.serve_blocked_lists();
        store.set_command_time(at.checked_add(1));
        // Putting `a` back finds the list expired, and drops it.
        drop(first);
        assert!(!store.entries.borrow().contains_key(&b"k"[..]));
        store.set_command_time(None);
        drop(second);
        assert!(!store.entries.borrow().contains_key(&b"k"[..]));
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
        let first = tests::pending_pop(&store, &[b"k"]).await;
        let second = tests::pending_pop(&store, &[b"k"]).await;
        for store in [&store, &replica] {
            store.rpush(b"k", &["a", "b"]).unwrap();
            store.entries.borrow_mut().get_mut(b"k").unwrap().expiry = Some(far);
        }
        store.serve_blocked_lists();
        replay(&replica, &store.take_list_effects().effects);
        for (waiter, expected) in [(first, &["a"][..]), (second, &["a", "b"])] {
            drop(waiter);
            replay(&replica, &store.take_list_effects().effects);
            assert_eq!(
                list::strings(replica.lrange(b"k", 0, -1).unwrap()),
                expected
            );
            assert_eq!(tests::expiry_of(&replica, b"k"), Some(far), "{expected:?}");
        }
        assert_eq!(
            list::strings(store.lrange(b"k", 0, -1).unwrap()),
            ["a", "b"]
        );
        assert_eq!(tests::expiry_of(&store, b"k"), Some(far));
    }

    /// A key that no longer holds a list serves no one, and the waiter is
    /// served by its other key.
    #[tokio::test]
    async fn a_ready_key_of_another_type_serves_no_one() {
        let store = Rc::new(Store::default());
        tokio::task::LocalSet::new()
            .run_until(async {
                let waiter = blocked_pop(&store, &[b"x", b"y"]).await;
                store.rpush(b"y", &["1"]).unwrap();
                store.set(b"y", Arc::from(&b"v"[..]), None);
                store.rpush(b"x", &["2"]).unwrap();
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
                let first = blocked_pop(&store, &[b"k"]).await;
                let second = blocked_pop(&store, &[b"k"]).await;
                store.rpush(b"k", &["a"]).unwrap();
                store.serve_blocked_lists();
                store.set(b"k", Arc::from(&b"v"[..]), None);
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
                                &[b"k"],
                                0.05,
                                || {
                                    waiting.set(true);
                                    Ok(())
                                },
                                Box::new(|| false),
                            )
                            .await
                            .map(tests::pair)
                            .unwrap()
                    }
                });
                while !waiting.get() {
                    tokio::task::yield_now().await;
                }
                let other = blocked_pop(&store, &[b"k"]).await;
                store.rpush(b"k", &["a"]).unwrap();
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
                    .blpop(&[b"k"], 0.001, || Ok(()), Box::new(|| false))
                    .await
                    .unwrap(),
                None
            );
        }
        assert!(store.list_waiters.borrow().is_empty());
    }
}
