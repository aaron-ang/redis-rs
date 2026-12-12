//! Client-side caching, as Redis' `tracking.c`: the keys each client in
//! `CLIENT TRACKING` mode has read, the prefixes `BCAST` clients follow,
//! and the invalidation messages a change to them sends, as pushes in
//! RESP3 or, to a RESP2 subscriber redirected to, on the
//! `__redis__:invalidate` channel.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, HashMap},
    rc::Rc,
};

use bytes::Bytes;

use super::clients::{flag, Client, Clients};
use super::resp::Proto;
use crate::data::Invalidation;

/// Redis' default `tracking-table-max-keys`.
pub const DEFAULT_MAX_KEYS: u64 = 1_000_000;

/// Keys changed, in byte order, each with the client whose command last
/// changed it, if one did.
type ChangedKeys = BTreeMap<Vec<u8>, Option<u64>>;

/// The keys changed under one `BCAST` prefix since they were last sent,
/// and the clients that follow it, as Redis' `bcastState`.
#[derive(Default)]
struct Bcast {
    clients: BTreeSet<u64>,
    /// A `NOLOOP` client is not sent those it changed.
    keys: ChangedKeys,
}

/// What an invalidation message carries.
enum Payload<'a> {
    Keys(&'a [&'a [u8]]),
    /// A flush, as a null in the protocol of the client that tracked.
    Flushed(Proto),
}

/// Every client's cached keys, and where their invalidations go.
pub struct Tracker {
    clients: Rc<Clients>,
    /// Each key a client in the default mode has read, with the clients
    /// that read it, as Redis' `TrackingTable`.
    keys: RefCell<HashMap<Vec<u8>, BTreeSet<u64>>>,
    /// The clients summed over every key, as Redis' `TrackingTableTotalItems`.
    items: Cell<usize>,
    /// The `BCAST` prefixes, in byte order, as Redis' `PrefixTable`.
    prefixes: RefCell<BTreeMap<Vec<u8>, Bcast>>,
    /// The clients with tracking on.
    tracking: RefCell<BTreeSet<u64>>,
    /// `tracking-table-max-keys`, or 0 for no limit.
    max_keys: Cell<u64>,
    /// How many times in a row the table was still past `max_keys` once
    /// the keys allowed were invalidated, as Redis' `timeout_counter`.
    over_limit: Cell<u64>,
    /// The client whose command runs, as Redis' `server.current_client`.
    current: Cell<Option<u64>>,
    /// Messages for `current` that go before its reply.
    before: RefCell<Vec<u8>>,
}

impl Tracker {
    #[must_use]
    pub fn new(clients: Rc<Clients>) -> Self {
        Self {
            clients,
            keys: RefCell::default(),
            items: Cell::new(0),
            prefixes: RefCell::default(),
            tracking: RefCell::default(),
            max_keys: Cell::new(DEFAULT_MAX_KEYS),
            over_limit: Cell::new(0),
            current: Cell::new(None),
            before: RefCell::default(),
        }
    }

    #[must_use]
    pub fn max_keys(&self) -> u64 {
        self.max_keys.get()
    }

    pub fn set_max_keys(&self, max: u64) {
        self.max_keys.set(max);
    }

    /// `INFO`'s `tracking_clients`.
    #[must_use]
    pub fn clients(&self) -> usize {
        self.tracking.borrow().len()
    }

    /// `INFO`'s `tracking_total_keys`.
    #[must_use]
    pub fn total_keys(&self) -> usize {
        self.keys.borrow().len()
    }

    /// `INFO`'s `tracking_total_items`.
    #[must_use]
    pub fn total_items(&self) -> usize {
        self.items.get()
    }

    /// `INFO`'s `tracking_total_prefixes`.
    #[must_use]
    pub fn total_prefixes(&self) -> usize {
        self.prefixes.borrow().len()
    }

    /// `client` turned tracking on, with the settings it has now, as
    /// Redis' `enableTracking`: a `BCAST` client follows its prefixes.
    pub fn enable(&self, client: &Client) {
        self.tracking.borrow_mut().insert(client.id);
        let tracking = client.tracking();
        if tracking.bcast {
            let mut prefixes = self.prefixes.borrow_mut();
            for prefix in &tracking.prefixes {
                prefixes
                    .entry(prefix.clone())
                    .or_default()
                    .clients
                    .insert(client.id);
            }
        }
    }

    /// `client` turns tracking off, or is gone, as Redis'
    /// `disableTracking`: called before its settings are cleared. The keys
    /// it read stay in the table until they change, as in Redis.
    pub fn disable(&self, client: &Client) {
        if !self.tracking.borrow_mut().remove(&client.id) {
            return;
        }
        let tracking = client.tracking();
        let mut prefixes = self.prefixes.borrow_mut();
        for prefix in &tracking.prefixes {
            if let Some(bcast) = prefixes.get_mut(prefix) {
                bcast.clients.remove(&client.id);
                if bcast.clients.is_empty() {
                    prefixes.remove(prefix);
                }
            }
        }
    }

    /// Remember that client `id` read `keys`, as Redis'
    /// `trackingRememberKeys`.
    pub fn remember<'a>(&self, id: u64, keys: impl IntoIterator<Item = &'a [u8]>) {
        let mut table = self.keys.borrow_mut();
        for key in keys {
            let added = match table.get_mut(key) {
                Some(clients) => clients.insert(id),
                None => table.insert(key.to_vec(), BTreeSet::from([id])).is_none(),
            };
            if added {
                self.items.set(self.items.get() + 1);
            }
        }
    }

    /// Take `change` to the keyspace: what the databases' tracking sink
    /// does.
    pub fn invalidate(&self, change: Invalidation<'_>) {
        match change {
            Invalidation::Written(key) => self.invalidate_key(key, false, true),
            Invalidation::Dropped(key) => self.invalidate_key(key, true, true),
            Invalidation::Flushed => self.flushed(),
        }
    }

    /// Run with client `id` as the one whose command runs, for `NOLOOP`
    /// and for the messages that go before its reply, which `before` holds
    /// in between, until the guard drops.
    pub fn enter<'a>(&'a self, id: u64, before: &'a mut Vec<u8>) -> Current<'a> {
        std::mem::swap(&mut *self.before.borrow_mut(), before);
        let previous = self.current.replace(Some(id));
        Current {
            tracker: self,
            previous,
            before,
        }
    }

    /// What Redis does in `beforeSleep`: send what the `BCAST` prefixes
    /// gathered, then invalidate keys while the table is past
    /// `tracking-table-max-keys`.
    pub fn before_sleep(&self) {
        self.broadcast();
        self.limit_keys();
    }

    /// As Redis' `trackingInvalidateKey`: `key` changed, so each client
    /// that read it is sent its invalidation, and it is no longer tracked.
    /// With `bcast`, the prefixes it falls under note it too. With
    /// `at_once`, the client whose command runs is sent it before its
    /// reply; otherwise after it.
    fn invalidate_key(&self, key: &[u8], at_once: bool, bcast: bool) {
        if bcast {
            self.note_for_prefixes(key);
        }
        let ids = {
            let mut table = self.keys.borrow_mut();
            // Most writes, with no client tracking, hash nothing.
            if table.is_empty() {
                return;
            }
            table.remove(key)
        };
        let Some(ids) = ids else {
            return;
        };
        self.items.set(self.items.get() - ids.len());
        let current = self.current.get();
        for id in ids {
            let Some(client) = self.clients.get(id) else {
                continue;
            };
            {
                let tracking = client.tracking();
                if !tracking.on || tracking.bcast || (tracking.noloop && current == Some(id)) {
                    continue;
                }
            }
            self.send(&client, &Payload::Keys(&[key]), at_once);
        }
    }

    /// As Redis' `trackingRememberKeyToBroadcast`.
    fn note_for_prefixes(&self, key: &[u8]) {
        let mut prefixes = self.prefixes.borrow_mut();
        if prefixes.is_empty() {
            return;
        }
        let current = self.current.get();
        for (prefix, bcast) in prefixes.iter_mut() {
            if key.starts_with(prefix) {
                bcast.keys.insert(key.to_vec(), current);
            }
        }
    }

    /// As Redis' `trackingInvalidateKeysOnFlush`: every client with
    /// tracking on is sent a null, and no key is tracked any more.
    fn flushed(&self) {
        let ids: Vec<u64> = self.tracking.borrow().iter().copied().collect();
        for id in ids {
            if let Some(client) = self.clients.get(id) {
                self.send(&client, &Payload::Flushed(client.proto()), true);
            }
        }
        self.keys.borrow_mut().clear();
        self.items.set(0);
    }

    /// As Redis' `trackingBroadcastInvalidationMessages`: for each prefix,
    /// in byte order, the keys changed under it, in byte order, to each
    /// client that follows it, but those it changed itself to a `NOLOOP`
    /// one.
    fn broadcast(&self) {
        let pending: Vec<(Vec<u64>, ChangedKeys)> = self
            .prefixes
            .borrow_mut()
            .values_mut()
            .filter(|bcast| !bcast.keys.is_empty())
            .map(|bcast| {
                let clients = bcast.clients.iter().copied().collect();
                (clients, std::mem::take(&mut bcast.keys))
            })
            .collect();
        for (clients, keys) in pending {
            for id in clients {
                let Some(client) = self.clients.get(id) else {
                    continue;
                };
                let noloop = client.tracking().noloop;
                let keys: Vec<&[u8]> = keys
                    .iter()
                    .filter(|(_, by)| !(noloop && **by == Some(id)))
                    .map(|(key, _)| &key[..])
                    .collect();
                if !keys.is_empty() {
                    self.send(&client, &Payload::Keys(&keys), false);
                }
            }
        }
    }

    /// As Redis' `trackingLimitUsedSlots`: invalidate keys until the table
    /// is back at `tracking-table-max-keys`, a hundred more each time in a
    /// row it is not.
    fn limit_keys(&self) {
        let max = usize::try_from(self.max_keys.get()).unwrap_or(usize::MAX);
        if max == 0 || self.total_keys() <= max {
            self.over_limit.set(0);
            return;
        }
        let effort = 100 * (self.over_limit.get() + 1);
        // Any keys: the table's order is its hasher's.
        let victims: Vec<Vec<u8>> = self
            .keys
            .borrow()
            .keys()
            .take(usize::try_from(effort).unwrap_or(usize::MAX))
            .cloned()
            .collect();
        for key in victims {
            self.invalidate_key(&key, false, false);
            if self.total_keys() <= max {
                self.over_limit.set(0);
                return;
            }
        }
        self.over_limit.set(self.over_limit.get() + 1);
    }

    /// As Redis' `sendTrackingMessage`: send `payload` to the client that
    /// `client` redirects to, or to `client` itself. A RESP3 client gets a
    /// push; a RESP2 one only on the redirect, if subscribed. A redirect
    /// to a client gone marks it broken, and tells a RESP3 `client`.
    fn send(&self, client: &Rc<Client>, payload: &Payload<'_>, at_once: bool) {
        let redirect = client.tracking().redirect;
        let target = if redirect == 0 {
            Rc::clone(client)
        } else {
            let found = u64::try_from(redirect)
                .ok()
                .and_then(|id| self.clients.get(id));
            let Some(target) = found else {
                client.tracking_mut().broken_redirect = true;
                if client.proto() == Proto::Resp3 {
                    let id = redirect.to_string();
                    let message = format!(">2\r\n$21\r\ntracking-redir-broken\r\n:{id}\r\n");
                    self.deliver(client, message.into_bytes(), at_once);
                }
                return;
            };
            target
        };
        let mut message = if target.proto() == Proto::Resp3 {
            b">2\r\n$10\r\ninvalidate\r\n".to_vec()
        } else if redirect != 0 && target.has(flag::PUBSUB) {
            b"*3\r\n$7\r\nmessage\r\n$20\r\n__redis__:invalidate\r\n".to_vec()
        } else {
            return;
        };
        match payload {
            Payload::Keys(keys) => {
                message.extend_from_slice(format!("*{}\r\n", keys.len()).as_bytes());
                for key in *keys {
                    message.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
                    message.extend_from_slice(key);
                    message.extend_from_slice(b"\r\n");
                }
            }
            Payload::Flushed(Proto::Resp2) => message.extend_from_slice(b"$-1\r\n"),
            Payload::Flushed(Proto::Resp3) => message.extend_from_slice(b"_\r\n"),
        }
        self.deliver(&target, message, at_once);
    }

    /// Queue `message` for `target`, before the reply of the command it
    /// runs if `at_once`.
    fn deliver(&self, target: &Client, message: Vec<u8>, at_once: bool) {
        if at_once && self.current.get() == Some(target.id) {
            self.before.borrow_mut().extend_from_slice(&message);
        } else if let Some(output) = target.output().as_ref() {
            output.push(Bytes::from(message));
        }
    }
}

/// While it lives, the client a command runs for is the one whose
/// command runs (see [`Tracker::enter`]).
pub struct Current<'a> {
    tracker: &'a Tracker,
    previous: Option<u64>,
    before: &'a mut Vec<u8>,
}

impl Drop for Current<'_> {
    fn drop(&mut self) {
        self.tracker.current.set(self.previous);
        std::mem::swap(&mut *self.tracker.before.borrow_mut(), self.before);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_read_by_several_clients_counts_once_per_client() {
        let tracker = Tracker::new(Rc::default());
        tracker.remember(1, [&b"a"[..], b"b"]);
        tracker.remember(2, [&b"a"[..]]);
        tracker.remember(2, [&b"a"[..]]);
        assert_eq!((tracker.total_keys(), tracker.total_items()), (2, 3));
        tracker.invalidate(Invalidation::Written(b"a"));
        assert_eq!((tracker.total_keys(), tracker.total_items()), (1, 1));
        tracker.invalidate(Invalidation::Flushed);
        assert_eq!((tracker.total_keys(), tracker.total_items()), (0, 0));
    }

    #[test]
    fn the_limit_invalidates_keys_until_the_table_fits() {
        let tracker = Tracker::new(Rc::default());
        tracker.set_max_keys(2);
        tracker.remember(1, [&b"a"[..], b"b", b"c", b"d"]);
        tracker.before_sleep();
        assert_eq!(tracker.total_keys(), 2);
        tracker.set_max_keys(0);
        tracker.remember(1, [&b"e"[..]]);
        tracker.before_sleep();
        assert_eq!(tracker.total_keys(), 3);
    }
}
