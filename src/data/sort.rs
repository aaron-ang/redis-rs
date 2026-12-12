//! The store side of `SORT`: the elements to sort, the strings its `BY`
//! and `GET` patterns name, and the list `STORE` writes.

use std::sync::Arc;

use anyhow::{bail, Result};

use super::db::{Store, Value};
use super::list::{Element, ListRecord};
use super::notify::Classes;
use super::sorted_set::SortedSetRecord;
use crate::types::RedisError;

impl Store {
    /// The list or sorted set at `key`, shared rather than copied, or
    /// `None` if the key is absent or has expired.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds another type.
    pub fn sort_source(&self, key: &[u8]) -> Result<Option<SortSource>> {
        let Some(entry) = self.read(key) else {
            return Ok(None);
        };
        match &entry.value {
            Value::List(list) => Ok(Some(SortSource::List(Arc::clone(list)))),
            Value::SortedSet(sorted_set) => Ok(Some(SortSource::SortedSet(Arc::clone(sorted_set)))),
            _ => bail!(RedisError::WrongType),
        }
    }

    /// The string at `key`, or `None` if the key is absent, has expired, or
    /// holds another type, as `SORT` looks up a pattern's key.
    #[must_use]
    pub fn sort_lookup(&self, key: &[u8]) -> Option<Arc<[u8]>> {
        match &self.read(key)?.value {
            Value::String(value) => Some(Arc::clone(value)),
            _ => None,
        }
    }

    /// `SORT ... STORE`: replace `key` with a list of `elements`, which must
    /// not be empty, with no expiry. As any new list, it wakes the clients
    /// blocked on the key.
    pub fn sort_store(&self, key: &[u8], elements: Vec<Element>) {
        let stored = elements.len();
        let list: ListRecord = elements.into_iter().collect();
        // As Redis' `setKey`, a key replaced counts as accessed by its
        // lookup and keeps its clock.
        let old = self.live(key).map(|entry| entry.lru());
        let replaced = self.put_restored(key, Value::List(Arc::new(list)), None, None, None);
        if let Some(lru) = old {
            if let Some(entry) = self.entries.borrow().get(key) {
                self.stamp_replacing(entry, || Some(lru));
            }
        }
        self.notify_stored(key, replaced, "list");
        self.notify(Classes::LIST, "sortstore", key);
        // A change for each element stored, as Redis counts, the first
        // counted by `put_restored`.
        self.dirtied(stored.saturating_sub(1));
    }
}

/// The list or sorted set `SORT` reads, held as Redis holds its elements'
/// objects while it sorts them: shared, so sorting borrows the elements
/// and only those `LIMIT` selects are copied.
pub enum SortSource {
    List(Arc<ListRecord>),
    SortedSet(Arc<SortedSetRecord>),
}

impl SortSource {
    /// The elements, in their native order.
    #[must_use]
    pub fn elements(&self) -> Vec<&[u8]> {
        match self {
            Self::List(list) => list.iter().collect(),
            Self::SortedSet(sorted_set) => sorted_set.members().collect(),
        }
    }
}
