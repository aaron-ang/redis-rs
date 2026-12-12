//! The `Store` operations behind `OBJECT` and `DEBUG OBJECT`, which
//! report how a key's value is held without counting as an access.

use anyhow::Result;

use super::db::{Entry, Store, Value};
use super::list::QuicklistStats;
use super::rdb;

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

impl Store {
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

    /// How many seconds ago `entry` was last looked up, as Redis'
    /// `estimateObjectIdleTime`, which allows for the clock wrapping.
    pub(super) fn idle_seconds(&self, entry: &Entry) -> u64 {
        let now = self.lru_clock();
        let then = entry.lru();
        if now >= then {
            u64::from(now - then)
        } else {
            u64::from(now) + u64::from(Self::LRU_CLOCK_MAX - then)
        }
    }
}
