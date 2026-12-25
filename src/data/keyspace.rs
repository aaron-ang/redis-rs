//! The `Store` operations behind the commands on keys of any type:
//! `KEYS`, `SCAN`, `RANDOMKEY`, `RENAME`, `COPY` and `MOVE`.

use anyhow::{bail, Result};

use crate::pattern;
use crate::types::RedisError;

use super::db::{Entry, ExpiryMode, Key, Store, Value};
use super::notify::Classes;

impl Entry {
    /// Whether this entry, at `key`, is a string Redis holds as `raw`: one
    /// that keeps that encoding under any other name.
    fn is_raw_string(&self, key: &[u8]) -> bool {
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

impl Store {
    /// `MOVE`: move `key`, with its expiry, to `dst`, unless it is missing
    /// here or already in `dst`, where an expired key is dropped first, as
    /// Redis' `moveCommand` looks both up for a write. Returns whether it
    /// moved. Watchers of the key in both databases count it as modified,
    /// and a client blocked on it in `dst` is signalled, as Redis' `dbAdd`
    /// does.
    pub fn move_to(&self, key: &[u8], dst: &Store) -> bool {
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
        // As Redis' `dbAddInternal`, the moved key starts its clock anew.
        dst.stamp_new(&entry);
        // Removed first, so the moved key keeps its own NO-EVICT flag.
        let old = {
            let mut entries = dst.entries.borrow_mut();
            let old = entries.remove(key);
            entries.insert(Key::from(key), entry);
            old
        };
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
        dst.notify(Classes::NEW, "new", key);
        self.notify(Classes::GENERIC, "move_from", key);
        dst.notify(Classes::GENERIC, "move_to", key);
        true
    }

    /// `KEYS`: the live keys that match `pattern`, with Redis' rules (see
    /// [`pattern::string_match`]).
    #[must_use]
    pub fn keys(&self, pattern: &[u8]) -> Vec<Key> {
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
            } else if all || pattern::string_match(pattern, key.as_bytes(), false) {
                matched.push(key.clone());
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

    /// `RENAME`, or with `nx` `RENAMENX`: move the value at `from` to `to`,
    /// with its expiry, replacing what `to` holds unless `nx`. Returns
    /// whether it moved, which a rename of a key to itself does not, nor
    /// `RENAMENX` onto a key that exists. As Redis, it touches watchers of
    /// both keys, wakes clients blocked on `to`, and counts the moved key
    /// as just accessed.
    ///
    /// # Errors
    /// Returns `NoSuchKey` if `from` is absent or has expired.
    pub fn rename(&self, from: &[u8], to: &[u8], nx: bool) -> Result<bool> {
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
        let new = entry.value.type_name();
        let old = self.add_moved(to, entry);
        self.dirtied(1);
        self.notify(Classes::NEW, "new", to);
        self.notify(Classes::GENERIC, "rename_from", from);
        self.notify(Classes::GENERIC, "rename_to", to);
        if let Some(old) = old {
            self.notify_overwritten(to, old, new);
        }
        Ok(true)
    }

    /// `COPY`: copy the value at `from` to `to` in the database `into`,
    /// which may be this one, with its expiry, replacing what `to` holds
    /// only if `replace`. Returns whether it copied. The copy shares the
    /// value until either is written, as every stored container is
    /// copy-on-write.
    pub fn copy(&self, from: &[u8], into: &Store, to: &[u8], replace: bool) -> bool {
        // As Redis' `copyCommand`, which reads the source.
        let Some(mut entry) = self.read(from).map(|entry| entry.clone()) else {
            return false;
        };
        if into.live(to).is_some() && !replace {
            return false;
        }
        entry.raw = entry.is_raw_string(from);
        let new = entry.value.type_name();
        let old = into.add_moved(to, entry);
        self.dirtied(1);
        into.notify(Classes::NEW, "new", to);
        into.notify(Classes::GENERIC, "copy_to", to);
        if let Some(old) = old {
            into.notify_overwritten(to, old, new);
        }
        true
    }

    /// Store `entry`, which `RENAME` or `COPY` made, at `key`, as Redis'
    /// `dbAddInternal`: it counts as just accessed, wakes the clients
    /// blocked on the key for its type, and a stream with IDMP IIDs is
    /// tracked under its new name. Watchers of `key` count it modified.
    /// Its clock starts anew, as Redis' `initObjectLRUOrLFU` starts it.
    /// Returns the type of the value it replaced, if any.
    fn add_moved(&self, key: &[u8], entry: Entry) -> Option<&'static str> {
        self.stamp_new(&entry);
        let (list, stream, idmp) = match &entry.value {
            Value::List(_) => (true, false, false),
            Value::Stream(stream) => (
                false,
                true,
                stream.idmp().is_some_and(|idmp| !idmp.is_empty()),
            ),
            _ => (false, false, false),
        };
        // Removed first, as Redis deletes the old key before it adds the
        // new one, so the key keeps the NO-EVICT flag of the one it came
        // from.
        let old = {
            let mut entries = self.entries.borrow_mut();
            let old = entries.remove(key);
            entries.insert(Key::from(key), entry);
            old
        };
        let replaced = old.map(|old| {
            let replaced = old.value.type_name();
            self.free_value(old.value);
            replaced
        });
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
        replaced
    }

    /// `SCAN`: visit keys from `cursor`, as [`ShardMap::scan`] does, until
    /// about `count` were looked at, and return the next cursor with the
    /// live keys among them that match `pattern` and, if given, hold the
    /// type named `type_`. As Redis, a key is matched before it is checked
    /// for expiry, and a leader drops a matched key that expired.
    ///
    /// [`ShardMap::scan`]: super::shard_map::ShardMap::scan
    pub fn scan(
        &self,
        cursor: u64,
        count: usize,
        pattern: Option<&[u8]>,
        type_: Option<&str>,
    ) -> (u64, Vec<Key>) {
        let mut keys = Vec::new();
        let mut expired = Vec::new();
        let drop_expired = self.expiry_mode() == ExpiryMode::Drop;
        // As Redis, which walks at most ten buckets per key asked for.
        let shards = count.saturating_mul(10).saturating_add(1);
        let next = self
            .entries
            .borrow()
            .scan(cursor, count, shards, |key, entry| {
                if pattern
                    .is_some_and(|pattern| !pattern::string_match(pattern, key.as_bytes(), false))
                {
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
                keys.push(key.clone());
            });
        for key in &expired {
            self.expire_if_needed(key);
        }
        (next, keys)
    }

    /// `RANDOMKEY`: a key picked at random, or `None` if there are none.
    /// It starts at a random key and walks on, wrapping around, to the
    /// first live one, so one call visits each key at most once. As in
    /// Redis, a leader drops the expired keys it passes, while a replica,
    /// which keeps expired keys until the leader's `DEL`, returns an
    /// expired key only if no key is live.
    #[must_use]
    pub fn random_key(&self) -> Option<Key> {
        let drop_expired = self.expiry_mode() == ExpiryMode::Drop;
        let mut expired = Vec::new();
        let picked = {
            let entries = self.entries.borrow();
            let start = random_below(entries.len())?;
            let mut walk = entries.iter().skip(start).chain(entries.iter().take(start));
            let live = walk.find_map(|(key, entry)| {
                if !self.expired(entry) {
                    return Some(key.clone());
                }
                if drop_expired {
                    expired.push(key.clone());
                }
                None
            });
            live.or_else(|| {
                (!drop_expired)
                    .then(|| entries.keys().nth(start).cloned())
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
    use std::{cell::Cell, rc::Rc, sync::Arc, time::SystemTime};

    use super::*;
    use crate::data::db::tests;

    #[test]
    fn rename_and_copy_keep_the_expiry() {
        let store = Store::default();
        let later = SystemTime::now() + std::time::Duration::from_secs(100);
        store.set(b"a", Arc::from(&b"v"[..]), Some(later));
        let expiry = tests::expiry_of(&store, b"a");
        assert!(expiry.is_some());
        assert!(store.copy(b"a", &store, b"b", false));
        assert!(store.rename(b"a", b"c", false).unwrap());
        assert_eq!(tests::expiry_of(&store, b"b"), expiry);
        assert_eq!(tests::expiry_of(&store, b"c"), expiry);
        // The destination's own expiry goes with what it held.
        store.set(b"d", Arc::from(&b"v"[..]), None);
        assert!(store.rename(b"d", b"c", false).unwrap());
        assert_eq!(tests::expiry_of(&store, b"c"), None);
        assert!(store.copy(b"b", &store, b"c", true));
        assert_eq!(tests::expiry_of(&store, b"c"), expiry);
    }

    #[test]
    fn rename_touches_watchers_of_both_keys_and_copy_of_the_destination() {
        let store = Store::default();
        let watch = |key| {
            let flag = Rc::new(Cell::new(false));
            store.add_watcher(key, Rc::clone(&flag));
            flag
        };
        store.set(b"a", Arc::from(&b"v"[..]), None);
        let (a, b) = (watch(b"a"), watch(b"b"));
        assert!(store.copy(b"a", &store, b"b", false));
        assert!(!a.get());
        assert!(b.get());
        let (a, c) = (watch(b"a"), watch(b"c"));
        assert!(store.rename(b"a", b"c", false).unwrap());
        assert!(a.get());
        assert!(c.get());
        // Neither touches anything when it moves nothing.
        let (b, c) = (watch(b"b"), watch(b"c"));
        assert!(!store.rename(b"b", b"c", true).unwrap());
        assert!(!store.copy(b"b", &store, b"c", false));
        assert!(!store.rename(b"b", b"b", false).unwrap());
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
                "rename" => assert!(store.rename(b"src", b"dst", false).unwrap()),
                _ => assert!(source.copy(b"src", store, b"dst", false)),
            };
            let pop = tests::pending_pop(&store, &[b"dst"]).await;
            source.rpush(b"src", &["a", "b"]).unwrap();
            move_to_dst(&store);
            store.serve_blocked_lists();
            let mut pop = pop;
            let std::task::Poll::Ready(popped) = futures::poll!(pop.as_mut()) else {
                panic!("the blocked BLPOP was not served ({how})");
            };
            let popped = popped.unwrap().unwrap();
            assert_eq!(
                (popped.key.as_bytes(), &*popped.value),
                (&b"dst"[..], &b"a"[..])
            );
            assert!(popped.served, "{how}");
            store.del(&[b"src", b"dst"]);
            source.del(&[b"src"]);

            let fields = vec![(b"f"[..].into(), b"v"[..].into())];
            tokio::task::LocalSet::new()
                .run_until(async {
                    let read = tests::read_after(&store, "dst", "$", || {
                        source.add_stream_entry(b"src", "1-1", fields).unwrap();
                        move_to_dst(&store);
                    })
                    .await;
                    assert_eq!(read, Some(vec!["1-1".to_owned()]), "{how}");
                })
                .await;
        }
    }

    #[test]
    fn a_raw_string_stays_raw_under_a_new_name() {
        let store = Store::default();
        let value: Arc<[u8]> = Arc::from(&[b'v'; 30][..]);
        let long_key = "k".repeat(20);
        store.set(long_key.as_bytes(), Arc::clone(&value), None);
        store.set(b"e", Arc::clone(&value), None);
        assert_eq!(store.object_encoding(long_key.as_bytes()), Some("raw"));
        assert_eq!(store.object_encoding(b"e"), Some("embstr"));
        assert!(store.rename(long_key.as_bytes(), b"r", false).unwrap());
        assert_eq!(store.object_encoding(b"r"), Some("raw"));
        // An embstr is checked again against its new name.
        assert!(store.copy(b"e", &store, long_key.as_bytes(), false));
        assert_eq!(store.object_encoding(long_key.as_bytes()), Some("raw"));
        // A new value is encoded afresh.
        store.set(b"r", value, None);
        assert_eq!(store.object_encoding(b"r"), Some("embstr"));
    }

    #[test]
    fn scan_skips_expired_keys_and_a_leader_drops_them() {
        let store = Store::default();
        let past = Some(SystemTime::now() - std::time::Duration::from_secs(1));
        for key in ["live", "gone", "other"] {
            store.set(key.as_bytes(), Arc::from(&b"v"[..]), None);
        }
        store.entries.borrow_mut().get_mut(b"gone").unwrap().expiry =
            Entry::new(Value::List(Arc::default()), past).expiry;
        store.entries.borrow_mut().get_mut(b"other").unwrap().expiry =
            Entry::new(Value::List(Arc::default()), past).expiry;

        // A replica's client sees none of them, and keeps them.
        store.set_expiry_mode(ExpiryMode::Hide);
        assert_eq!(store.scan(0, 10, None, None), (0, vec![Key::from("live")]));
        assert_eq!(store.entries.borrow().len(), 3);

        // A leader drops only the expired keys the pattern matched.
        store.set_expiry_mode(ExpiryMode::Drop);
        assert_eq!(store.scan(0, 10, Some(b"g*"), None), (0, vec![]));
        assert_eq!(tests::expired_keys(&store), ["gone"]);
        assert!(store.entries.borrow().contains_key(&b"other"[..]));
        assert_eq!(
            store.scan(0, 10, None, Some("string")),
            (0, vec![Key::from("live")])
        );
        assert_eq!(store.scan(0, 10, None, Some("list")), (0, vec![]));
    }
}
