//! `DUMP` and `RESTORE`: one value in Redis' serialized form, and back.

use std::time::SystemTime;

use anyhow::Result;

use super::db::{Entry, Key, Store, Value};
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
    /// `DUMP`: the value at `key` serialized as Redis does, or `None` if
    /// the key is absent or has expired.
    ///
    /// # Errors
    /// Returns an error if a stream ID does not fit the RDB format.
    pub fn dump(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let value = self.live(key).map(|entry| entry.value.clone());
        value.map(|value| rdb::dump(&value)).transpose()
    }

    /// `RESTORE`: store `value` at `key` with `expiry`, replacing whatever
    /// is there, as a new key: the old value's expiry does not carry over.
    /// As Redis' `dbAdd`, it wakes the clients blocked on the key, and, as
    /// `streamKeyLoaded`, a stream with IDMP IIDs is tracked for them to
    /// expire.
    ///
    /// The key counts as last accessed `idle` seconds ago, as `RESTORE`'s
    /// `IDLETIME` sets it with Redis' `objectSetLRUOrLFU`, or now.
    pub fn restore(&self, key: &str, value: Value, expiry: Option<SystemTime>, idle: Option<i64>) {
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
        let clock = self.lru_clock();
        entry.touch(match idle {
            // An access before the clock last wrapped is stored past
            // `LRU_CLOCK_MAX`'s wrap, as Redis does, and its 24-bit field
            // keeps the low bits of anything further back.
            Some(idle) => {
                let mut at = i64::from(clock) - idle;
                if at < 0 {
                    at += i64::from(Store::LRU_CLOCK_MAX);
                }
                u32::try_from(at.rem_euclid(1 << 24)).unwrap_or(0)
            }
            None => clock,
        });
        let old = self.entries.borrow_mut().insert(Key::from(key), entry);
        if let Some(old) = old {
            self.free_value(old.value);
        }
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
    }
}
