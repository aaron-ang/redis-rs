//! Clients blocked in `XREAD`: their registration on the keys they wait
//! on, the signals writes and loads send them, and serving them once a
//! command has run.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashSet},
    rc::Rc,
    sync::Arc,
};

use ahash::RandomState;
use anyhow::{bail, Result};
use tokio::{sync::mpsc, time};

use crate::data::stream::{
    self, StreamEntryId, StreamRecord, StreamValue, XReadBudget, XReadLimits,
};
use crate::types::{RedisError, XReadBlockType};

use super::{Entry, ExpiryMode, Key, Store, Value};

/// Wakes a blocked `XREAD`, which then reads the store again. A wake-up
/// carries no entry, since the stream may change before the reader runs.
type StreamSender = mpsc::Sender<()>;

/// One key's blocked `XREAD`s, by the ID of each read, so a read that ends
/// removes its own without scanning the others. IDs increase, so the map
/// keeps the order the reads blocked in. With each sender is the signal
/// set when the key gets an entry or a snapshot loads, so the reader
/// knows which keys woke it.
pub(super) type StreamWaiters =
    BTreeMap<u64, (Rc<Cell<StreamSignal>>, StreamSender, Rc<StreamServe>)>;

/// One blocked `XREAD`'s read, which [`Store::serve_blocked_lists`] runs
/// for it right after a command signals one of its keys, as Redis serves
/// it then, and what that read gave it, for the reader to take when it
/// runs.
pub(super) struct StreamServe {
    /// Each key read, in argument order, with the ID read after.
    starts: Vec<(Key, StreamEntryId)>,
    limits: XReadLimits,
    /// The entries, or the error, the read gave once it was served.
    served: RefCell<Option<StreamServed>>,
}

/// What a served `XREAD` read: entries by key, or the error it failed with.
type StreamServed = Result<Vec<(Key, StreamValue)>>;

/// How a key a blocked `XREAD` waits on was signalled since the reader
/// last ran, and so how it is checked for a stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct StreamSignal {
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

/// What a blocked `XREAD` waits for, so [`Store::stream_read_ready`] can
/// tell whether its read, run again now, would serve it.
pub struct StreamReady {
    /// Each key waited on, once, with the signal set when it gets an entry.
    signals: Vec<(Key, Rc<Cell<StreamSignal>>)>,
    serve: Rc<StreamServe>,
}

/// The waiters one blocked `XREAD` registered, removed when it ends.
struct StreamWait<'a> {
    store: &'a Store,
    /// Each key waited on, once, with the signal set when it gets an entry.
    keys: Vec<(Key, Rc<Cell<StreamSignal>>)>,
    serve: Rc<StreamServe>,
    id: u64,
}

impl<'a> StreamWait<'a> {
    /// Registers a wait on each of `keys`, which holds no key twice.
    fn register(
        store: &'a Store,
        keys: &[&[u8]],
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
                    .entry(Key::from(key))
                    .or_default()
                    .insert(id, (Rc::clone(&ready), tx.clone(), Rc::clone(&serve)));
                (Key::from(key), ready)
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

impl Store {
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
    pub(super) fn serve_blocked_streams(&self) {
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
                    .map(|(key, start)| {
                        let stream = self.read_stream_in_place(key)?;
                        if stream.is_none() {
                            // As the `XREAD` Redis runs again to serve it.
                            self.notify_miss(key);
                        }
                        Ok((key.as_bytes(), *start, stream))
                    })
                    .collect::<Result<Vec<_>>>()
                    .map(|streams| {
                        Self::read_streams_after(streams, serve.limits, |key| {
                            self.notify_miss(key);
                        })
                        .into_iter()
                        .map(|(key, value)| (Key::from(key), value))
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

    /// Wake every `XREAD` on `key`, which just got an entry or was loaded
    /// from a snapshot. As Redis
    /// signals the key whatever the entry's ID, a reader whose start is
    /// past it runs again too, and so fails if another of its keys now
    /// holds another type. Each stays registered until its read ends,
    /// since what it reads when it runs may still be nothing.
    pub(in crate::data) fn notify_stream_waiters(&self, key: &[u8]) {
        let waiters = self.stream_waiters.borrow();
        let Some(list) = waiters.get(key) else {
            return;
        };
        // An AOF replayed with readers held signals as a client's command
        // does, for the command that loads to serve them once it ends.
        let by_leader = self.expiry_mode() == ExpiryMode::Ignore && !self.shared.readers_held.get();
        // Each of the key's waiters is signalled at once, so the first
        // tells whether the key is already listed for this command.
        let listed = list
            .values()
            .next()
            .is_some_and(|(ready, _, _)| ready.get().leader_pending);
        if by_leader && !listed {
            self.leader_signalled.borrow_mut().push(Key::from(key));
            self.list_pending();
        }
        if !by_leader && self.ready_stream_set.borrow_mut().insert(Key::from(key)) {
            self.ready_streams.borrow_mut().push(Key::from(key));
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
    fn live_stream(&self, key: &[u8]) -> Option<Arc<StreamRecord>> {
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
    fn holds_stream(&self, key: &[u8]) -> bool {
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
            .map(|(key, start)| Ok((key.as_bytes(), *start, self.peek_stream(key)?)))
            .collect::<Result<Vec<_>>>()
            .map_or(true, |streams| {
                !Self::read_streams_after(streams, ready.serve.limits, |_| {}).is_empty()
            })
    }

    /// [`peek_stream`](Self::peek_stream), counting an access to a key
    /// that has not expired, as the read Redis runs for a served `XREAD`
    /// does.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-stream value.
    fn read_stream_in_place(&self, key: &[u8]) -> Result<Option<Arc<StreamRecord>>> {
        if let Some(entry) = self.entries.borrow().get(key) {
            if !self.expired(entry) {
                self.accessed(entry);
            }
        }
        self.peek_stream(key)
    }

    /// [`stream_to_read`](Self::stream_to_read), but an expired key is
    /// left in place rather than dropped.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-stream value.
    fn peek_stream(&self, key: &[u8]) -> Result<Option<Arc<StreamRecord>>> {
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
    fn stream_to_read(&self, key: &[u8]) -> Result<Option<Arc<StreamRecord>>> {
        match self.read(key).as_deref() {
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
    /// no further stream is taken from `streams`. Each missing stream
    /// taken is given to `miss`, for a read to report it as Redis' second
    /// lookup of each key does.
    fn read_streams_after<'k>(
        streams: impl IntoIterator<Item = (&'k [u8], StreamEntryId, Option<Arc<StreamRecord>>)>,
        limits: XReadLimits,
        mut miss: impl FnMut(&[u8]),
    ) -> Vec<(&'k [u8], StreamValue)> {
        let mut budget = XReadBudget::new(limits);
        let mut res = Vec::new();
        let mut streams = streams.into_iter();
        while !budget.is_spent() {
            let Some((key, start, stream)) = streams.next() else {
                break;
            };
            if stream.is_none() {
                miss(key);
            }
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
        Ok(match stream::until_nul(start_id) {
            "$" => last,
            // The newest entry, which the last ID may be past once entries
            // were trimmed; with none, any entry, as after `0`.
            "+" => newest.and_then(StreamEntryId::prev).unwrap_or_default(),
            _ => StreamEntryId::parse_strict(start_id)?,
        })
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
        streams: &[(&'k [u8], &str)],
        block_option: XReadBlockType,
        limits: XReadLimits,
        before_wait: impl FnMut() -> Result<()>,
    ) -> Result<Vec<(&'k [u8], StreamValue)>> {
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
        streams: &[(&'k [u8], &str)],
        block_option: XReadBlockType,
        limits: XReadLimits,
        mut before_wait: impl FnMut() -> Result<()>,
        on_block: impl FnOnce(StreamReady),
    ) -> Result<Vec<(&'k [u8], StreamValue)>> {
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

        let mut res = Self::read_streams_after(found, limits, |key| self.notify_miss(key));
        if block_option == XReadBlockType::NoWait || !res.is_empty() {
            return Ok(res);
        }
        // Nothing was read, so every stream waits, a key named twice once.
        let mut keys: Vec<&[u8]> = starts.iter().map(|&(key, _)| key).collect();
        keys.sort_unstable();
        keys.dedup();
        let (tx, mut rx) = mpsc::channel(1);
        // Removed again however the read ends: served, timed out, failed,
        // or dropped.
        let serve = Rc::new(StreamServe {
            starts: starts
                .iter()
                .map(|&(key, start)| (Key::from(key), start))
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
        let served = |found: Vec<(Key, StreamValue)>| {
            let mut names = starts.iter().map(|&(name, _)| name);
            found
                .into_iter()
                .filter_map(|(key, value)| Some((names.find(|&name| key == *name)?, value)))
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
                // Its signals kept, for the command that loads to serve it
                // (see `Databases::hold_readers`).
                if self.shared.readers_held.get() {
                    continue;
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
                    res = Self::read_streams_after(streams, limits, |key| self.notify_miss(key));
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
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::AtomicBool, time::SystemTime};

    use tokio::time::Duration;

    use super::super::tests;
    use super::*;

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
                                &[(b"s", "$")],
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
                store.add_stream_entry(b"s", "1-1", vec![]).unwrap();
                let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
                store.set(b"s", Arc::from(&b"v"[..]), past);
                tokio::task::yield_now().await;
                assert_eq!(waits.get(), 2);
                assert_eq!(tests::expired_keys(&store), ["s"]);
                blocked.abort();
            })
            .await;
    }

    /// A stream named twice answers once per start, in argument order, as
    /// in Redis, whether the read finds entries at once or after a wait.
    #[tokio::test]
    async fn xread_answers_each_stream_argument() {
        let store = Rc::new(Store::default());
        let add = |key, id| {
            store
                .add_stream_entry(key, id, vec![(b"f"[..].into(), b"v"[..].into())])
                .unwrap();
        };
        add(b"s", "1-1");
        add(b"s", "2-1");
        add(b"t", "1-1");
        let read = store
            .get_bulk_stream_entries(
                &[(b"s", "0-0"), (b"t", "0"), (b"s", "1-1")],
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
        add(b"d", "1-0");
        tokio::task::LocalSet::new()
            .run_until(async {
                let reader = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        let read = store
                            .get_bulk_stream_entries(
                                &[(b"e", "0-0"), (b"d", "$"), (b"e", "1-0"), (b"d", "$")],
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
                add(b"d", "2-0");
                add(b"e", "2-0");
                let two = || vec!["2-0".to_owned()];
                assert_eq!(
                    reader.await.unwrap(),
                    [("e", two()), ("d", two()), ("e", two()), ("d", two())]
                );
            })
            .await;
    }

    /// Each reply entry of `XREAD` as its key and entry IDs, in order.
    fn all_entry_ids<'k>(read: &[(&'k [u8], StreamValue)]) -> Vec<(&'k str, Vec<String>)> {
        read.iter()
            .map(|(key, entries)| {
                let key = std::str::from_utf8(key).unwrap();
                (key, entries.iter().map(|(id, _)| id.to_string()).collect())
            })
            .collect()
    }

    /// A reader woken by a snapshot that finds nothing after its start
    /// waits again, and a later `XADD` still wakes it.
    #[tokio::test]
    async fn a_reader_woken_by_a_snapshot_stays_registered() {
        let leader = Store::default();
        leader
            .add_stream_entry(b"s", "1-1", vec![(b"f"[..].into(), b"v"[..].into())])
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
                                &[(b"s", "5-0")],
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
                    .add_stream_entry(b"s", "6-1", vec![(b"f"[..].into(), b"v"[..].into())])
                    .unwrap();
                let read = tokio::time::timeout(Duration::from_secs(1), read)
                    .await
                    .expect("XREAD still blocked")
                    .unwrap();
                assert_eq!(tests::entry_ids(&read, b"s"), ["6-1"]);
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
            .add_stream_entry(b"s", "1-1", vec![(b"f"[..].into(), b"v"[..].into())])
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
                                &[(b"s", "0")],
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
                store.del(&[b"s"]);
                let read = tokio::time::timeout(Duration::from_secs(1), read)
                    .await
                    .expect("XREAD still blocked")
                    .unwrap();
                assert_eq!(tests::entry_ids(&read, b"s"), ["1-1"]);
            })
            .await;
    }

    #[tokio::test]
    async fn blocked_xread_wakes_once_its_stream_is_created() {
        let store = Rc::new(Store::default());
        let fields = || vec![(b"f"[..].into(), b"v"[..].into())];
        let add = |key, id| {
            store.add_stream_entry(key, id, fields()).unwrap();
        };
        tokio::task::LocalSet::new()
            .run_until(async {
                // A stream that does not exist yet.
                let read = tests::read_after(&store, "new", "$", || add(b"new", "1-1")).await;
                assert_eq!(read, Some(vec!["1-1".to_owned()]));

                // A stream deleted, then created again.
                add(b"del", "1-1");
                let read = tests::read_after(&store, "del", "$", || {
                    store.del(&[b"del"]);
                    add(b"del", "2-1");
                })
                .await;
                assert_eq!(read, Some(vec!["2-1".to_owned()]));

                // A stream that expired, then created again.
                add(b"exp", "1-1");
                let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
                store.entries.borrow_mut().get_mut(b"exp").unwrap().expiry =
                    Entry::new(Value::List(Arc::default()), past).expiry;
                let read = tests::read_after(&store, "exp", "0", || add(b"exp", "1-1")).await;
                assert_eq!(read, Some(vec!["1-1".to_owned()]));

                // An entry appended to an expired stream, as a replica does
                // before the leader's `DEL`, runs the read again, which finds
                // the stream hidden and keeps waiting. Its recreation serves
                // the reader.
                add(b"hidden", "1-1");
                store
                    .entries
                    .borrow_mut()
                    .get_mut(b"hidden")
                    .unwrap()
                    .expiry = Entry::new(Value::List(Arc::default()), past).expiry;
                store.set_expiry_mode(ExpiryMode::Hide);
                let reader = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[(b"hidden", "0")],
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
                add(b"hidden", "2-1");
                store.set_expiry_mode(ExpiryMode::Hide);
                tokio::task::yield_now().await;
                assert!(!reader.is_finished());
                store.del(&[b"hidden"]);
                add(b"hidden", "3-1");
                let read = reader.await.unwrap();
                let ids = tests::entry_ids(&read, b"hidden");
                assert_eq!(ids, ["3-1"]);
                store.set_expiry_mode(ExpiryMode::Drop);

                // Only an entry after the start ID wakes the reader.
                let read =
                    tests::read_after(&store, "strict", "5-0", || add(b"strict", "5-0")).await;
                assert_eq!(read, None);
                tokio::task::yield_now().await;

                // A key named twice wakes on an entry after either start.
                let reader = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[(b"dup", "0-0"), (b"dup", "100-0")],
                                XReadBlockType::WaitIndefinitely,
                                XReadLimits::default(),
                                || Ok(()),
                            )
                            .await
                            .unwrap()
                    }
                });
                tokio::task::yield_now().await;
                add(b"dup", "1-0");
                tokio::task::yield_now().await;
                assert!(reader.is_finished());
                let read = reader.await.unwrap();
                // Only the first start has an entry after it.
                assert_eq!(read.len(), 1);
                assert_eq!(tests::entry_ids(&read, b"dup"), ["1-0"]);

                // Every read removed its waiters, woken or not.
                assert!(store.stream_waiters.borrow().is_empty());
            })
            .await;
    }

    #[tokio::test]
    async fn woken_xread_reads_the_store_again() {
        let store = Rc::new(Store::default());
        let fields = || vec![(b"f"[..].into(), b"v"[..].into())];
        let add = |key, id| {
            store.add_stream_entry(key, id, fields()).unwrap();
        };
        tokio::task::LocalSet::new()
            .run_until(async {
                // A replica's reader is woken by the leader's append to a
                // live stream, which expires before the reader runs. A new
                // read would find no stream, so the reader keeps waiting.
                add(b"s", "1-1");
                let soon = Some(SystemTime::now() + std::time::Duration::from_secs(60));
                store.entries.borrow_mut().get_mut(b"s").unwrap().expiry =
                    Entry::new(Value::List(Arc::default()), soon).expiry;
                store.set_expiry_mode(ExpiryMode::Hide);
                let reader = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[(b"s", "$")],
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
                add(b"s", "2-1");
                store.set_expiry_mode(ExpiryMode::Hide);
                let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
                store.entries.borrow_mut().get_mut(b"s").unwrap().expiry =
                    Entry::new(Value::List(Arc::default()), past).expiry;
                tokio::task::yield_now().await;
                assert!(!reader.is_finished());
                assert_eq!(store.db_size(), 1);

                // It still waits after its start, which `$` fixed at 1-1.
                store.del(&[b"s"]);
                add(b"s", "1-2");
                let read = reader.await.unwrap();
                assert_eq!(tests::entry_ids(&read, b"s"), ["1-2"]);
                store.set_expiry_mode(ExpiryMode::Drop);

                // It returns every entry after its start, not only the one
                // that woke it, as Redis does.
                add(b"many", "1-1");
                let read = tests::read_after(&store, "many", "$", || {
                    add(b"many", "2-1");
                    add(b"many", "3-1");
                })
                .await;
                assert_eq!(read, Some(vec!["2-1".to_owned(), "3-1".to_owned()]));

                // A key that holds another type when the reader runs does
                // not serve it.
                let read = tests::read_after(&store, "typed", "$", || {
                    add(b"typed", "1-1");
                    store.del(&[b"typed"]);
                    store.set(b"typed", Arc::from(&b"v"[..]), None);
                })
                .await;
                assert_eq!(read, None);

                // A read woken for nothing still ends at its timeout.
                let reader = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[(b"gone", "$")],
                                XReadBlockType::Wait(Duration::from_millis(50)),
                                XReadLimits::default(),
                                || Ok(()),
                            )
                            .await
                            .unwrap()
                    }
                });
                tokio::task::yield_now().await;
                add(b"gone", "1-1");
                store.del(&[b"gone"]);
                assert!(reader.await.unwrap().is_empty());

                tokio::task::yield_now().await;
                assert!(store.stream_waiters.borrow().is_empty());
            })
            .await;
    }

    fn add_entry(store: &Store, key: &[u8], id: &str) {
        store
            .add_stream_entry(key, id, vec![(b"f"[..].into(), b"v"[..].into())])
            .unwrap();
    }

    /// Make `key` expired, as on a replica the leader's `DEL` is due for.
    fn expire_now(store: &Store, key: &[u8]) {
        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        store.entries.borrow_mut().get_mut(key).unwrap().expiry =
            Entry::new(Value::List(Arc::default()), past).expiry;
    }

    fn set_string(store: &Store, key: &[u8]) {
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

    /// What a blocked `XREAD` gives: each key read, with its entries.
    type Read = Result<Vec<(&'static [u8], StreamValue)>>;

    fn block_xread(
        store: &Rc<Store>,
        keys: &'static [(&'static [u8], &'static str)],
    ) -> tokio::task::JoinHandle<Read> {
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
                add_entry(&store, b"s", "1-1");
                expire_now(&store, b"s");
                let reader = block_xread(&store, &[(b"s", "0"), (b"str", "0")]);
                tokio::task::yield_now().await;
                leader_writes(&store, || set_string(&store, b"str")).await;
                leader_writes(&store, || add_entry(&store, b"s", "2-1")).await;
                tokio::task::yield_now().await;
                assert!(reader.is_finished());
                assert_wrongtype(reader.await.unwrap());

                // The same when the leader's `DEL` of the stream arrives in
                // the same batch, before the reader runs: Redis serves the
                // reader after each of the leader's commands.
                add_entry(&store, b"b", "1-1");
                expire_now(&store, b"b");
                let reader = block_xread(&store, &[(b"b", "0"), (b"bstr", "0")]);
                tokio::task::yield_now().await;
                leader_writes(&store, || set_string(&store, b"bstr")).await;
                leader_writes(&store, || add_entry(&store, b"b", "2-1")).await;
                leader_writes(&store, || {
                    store.del(&[b"b"]);
                })
                .await;
                tokio::task::yield_now().await;
                assert!(reader.is_finished());
                assert_wrongtype(reader.await.unwrap());

                // The read runs right after the leader's append, as in
                // Redis, so a key the leader sets to a string later does
                // not fail it, and does not wake it either.
                add_entry(&store, b"o", "1-1");
                expire_now(&store, b"o");
                let reader = block_xread(&store, &[(b"o", "0"), (b"ostr", "0")]);
                tokio::task::yield_now().await;
                leader_writes(&store, || add_entry(&store, b"o", "2-1")).await;
                leader_writes(&store, || set_string(&store, b"ostr")).await;
                tokio::task::yield_now().await;
                assert!(!reader.is_finished());
                leader_writes(&store, || {
                    store.del(&[b"ostr", b"o"]);
                    add_entry(&store, b"o", "3-1");
                })
                .await;
                let read = reader.await.unwrap().unwrap();
                assert_eq!(tests::entry_ids(&read, b"o"), ["3-1"]);

                // A block that appends to the stream and then sets it to a
                // string is checked after its last command, as Redis does
                // after `EXEC`, so it does not serve the reader.
                add_entry(&store, b"m", "1-1");
                expire_now(&store, b"m");
                let reader = block_xread(&store, &[(b"m", "0")]);
                tokio::task::yield_now().await;
                leader_writes(&store, || {
                    add_entry(&store, b"m", "2-1");
                    set_string(&store, b"m");
                })
                .await;
                tokio::task::yield_now().await;
                assert!(!reader.is_finished());
                reader.abort();
                let _ = reader.await;

                // With every key a stream, the read finds the expired
                // stream missing, and keeps waiting until the leader's
                // `DEL` and a new entry.
                add_entry(&store, b"t", "1-1");
                expire_now(&store, b"t");
                let reader = block_xread(&store, &[(b"t", "0")]);
                tokio::task::yield_now().await;
                leader_writes(&store, || add_entry(&store, b"t", "2-1")).await;
                tokio::task::yield_now().await;
                assert!(!reader.is_finished());
                leader_writes(&store, || {
                    store.del(&[b"t"]);
                    add_entry(&store, b"t", "3-1");
                })
                .await;
                let read = reader.await.unwrap().unwrap();
                assert_eq!(tests::entry_ids(&read, b"t"), ["3-1"]);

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
                add_entry(&snapshot, b"u", "1-1");
                expire_now(&snapshot, b"u");
                set_string(&snapshot, b"ustr");
                let rdb = snapshot
                    .snapshot()
                    .into_rdb(&AtomicBool::new(false))
                    .unwrap();
                let reader = block_xread(&store, &[(b"u", "0"), (b"ustr", "0")]);
                tokio::task::yield_now().await;
                store.load_rdb(&rdb).unwrap();
                tokio::task::yield_now().await;
                assert!(!reader.is_finished());

                // After the reader ran again and kept waiting, the
                // leader's append looks the stream up as the leader's
                // client.
                leader_writes(&store, || add_entry(&store, b"u", "2-1")).await;
                tokio::task::yield_now().await;
                assert!(reader.is_finished());
                assert_wrongtype(reader.await.unwrap());

                tokio::task::yield_now().await;
                assert!(store.stream_waiters.borrow().is_empty());
            })
            .await;
    }

    /// Serving a blocked `XREAD` reads each of its keys as an access, as
    /// the read Redis runs for it does, though it leaves expired keys.
    #[tokio::test]
    async fn serving_a_blocked_xread_counts_as_an_access_to_its_keys() {
        let store = Rc::new(Store::default());
        store.shared.lru_clock.set(100);
        store
            .add_stream_entry(b"t", "1-1", vec![(b"f"[..].into(), b"v"[..].into())])
            .unwrap();
        tokio::task::LocalSet::new()
            .run_until(async {
                let read = tokio::task::spawn_local({
                    let store = Rc::clone(&store);
                    async move {
                        store
                            .get_bulk_stream_entries(
                                &[(b"s", "0"), (b"t", "5-0")],
                                XReadBlockType::WaitIndefinitely,
                                XReadLimits::default(),
                                || Ok(()),
                            )
                            .await
                            .unwrap()
                    }
                });
                tokio::task::yield_now().await;
                store.entries.borrow()[b"t"].touch(95);
                assert_eq!(store.object_idletime(b"t"), Some(5));
                store
                    .add_stream_entry(b"s", "1-1", vec![(b"f"[..].into(), b"v"[..].into())])
                    .unwrap();
                store.serve_blocked_lists();
                assert_eq!(store.object_idletime(b"t"), Some(0));
                let read = read.await.unwrap();
                assert_eq!(tests::entry_ids(&read, b"s"), ["1-1"]);
            })
            .await;
    }
}
