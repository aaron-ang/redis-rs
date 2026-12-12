//! `DUMP` and `RESTORE`: one value in Redis' serialized form, and back.

use std::time::SystemTime;

use anyhow::Result;

use super::db::{Entry, Key, Store, Value};
use super::notify::Classes;
use super::rdb;

/// Check a `DUMP` payload's RDB version and checksum, as `RESTORE` does
/// before it reads the value.
///
/// # Errors
/// Returns `DumpPayload` if they are wrong.
pub fn check_dump(payload: &[u8]) -> Result<()> {
    rdb::check_dump(payload)
}

/// The value a `DUMP` payload holds, once [`check_dump`] accepted it.
///
/// # Errors
/// Returns `BadDataFormat` if the value cannot be read or is of a type the
/// store cannot hold.
pub fn load_dump(payload: &[u8]) -> Result<Value> {
    rdb::restore(payload)
}

impl Store {
    /// `DUMP`: the value at `key` serialized as Redis does, its strings
    /// compressed as `rdbcompression` says, or `None` if the key is absent
    /// or has expired.
    ///
    /// # Errors
    /// Returns an error if a stream ID does not fit the RDB format.
    pub fn dump(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let value = self.read(key).map(|entry| entry.value.clone());
        let compress = self.shared.rdb_compression.get();
        value.map(|value| rdb::dump(&value, compress)).transpose()
    }

    /// `RESTORE`: store `value` at `key` with `expiry`, replacing whatever
    /// is there, as a new key: the old value's expiry does not carry over.
    /// As Redis' `dbAdd`, it wakes the clients blocked on the key, and, as
    /// `streamKeyLoaded`, a stream with IDMP IIDs is tracked for them to
    /// expire.
    ///
    /// The key counts as last accessed `idle` seconds ago, or as read
    /// `freq` times, as `RESTORE`'s `IDLETIME` and `FREQ` set it with
    /// Redis' `objectSetLRUOrLFU`, or as new.
    pub fn restore(
        &self,
        key: &[u8],
        value: Value,
        expiry: Option<SystemTime>,
        idle: Option<i64>,
        freq: Option<u8>,
    ) {
        let new = value.type_name();
        let replaced = self.put_restored(key, value, expiry, idle, freq);
        self.notify(Classes::NEW, "new", key);
        self.notify(Classes::GENERIC, "restore", key);
        if let Some(old) = replaced {
            self.notify_overwritten(key, old, new);
        }
    }

    /// [`Store::restore`] without its events. Returns the type of the
    /// value it replaced, if any.
    pub(super) fn put_restored(
        &self,
        key: &[u8],
        value: Value,
        expiry: Option<SystemTime>,
        idle: Option<i64>,
        freq: Option<u8>,
    ) -> Option<&'static str> {
        let (list, stream, idmp) = match &value {
            Value::List(_) => (true, false, false),
            Value::Stream(stream) => (
                false,
                true,
                stream.idmp().is_some_and(|idmp| !idmp.is_empty()),
            ),
            _ => (false, false, false),
        };
        self.notify_watchers(key);
        let entry = Entry::new(value, expiry);
        self.stamp_loaded(&entry, idle, freq);
        let old = self.entries.borrow_mut().insert(Key::from(key), entry);
        let replaced = old.map(|old| {
            let replaced = old.value.type_name();
            self.free_value(old.value);
            replaced
        });
        self.dirtied(1);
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
}
