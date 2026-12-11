//! The store side of `SORT`: the elements to sort, the strings its `BY`
//! and `GET` patterns name, and the list `STORE` writes.

use std::sync::Arc;

use anyhow::{bail, Result};

use super::db::{Store, Value};
use super::list::ListRecord;
use crate::types::RedisError;

impl Store {
    /// The elements of the list or sorted set at `key`, in their native
    /// order, or `None` if the key is absent or has expired.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds another type.
    pub fn sort_elements(&self, key: &str) -> Result<Option<Vec<String>>> {
        let Some(entry) = self.live(key) else {
            return Ok(None);
        };
        match &entry.value {
            Value::List(list) => Ok(Some(list.iter().cloned().collect())),
            Value::SortedSet(sorted_set) => Ok(Some(sorted_set.range(0, -1))),
            _ => bail!(RedisError::WrongType),
        }
    }

    /// The string at `key`, or `None` if the key is absent, has expired, or
    /// holds another type, as `SORT` looks up a pattern's key.
    #[must_use]
    pub fn sort_lookup(&self, key: &str) -> Option<Arc<[u8]>> {
        match &self.live(key)?.value {
            Value::String(value) => Some(Arc::clone(value)),
            _ => None,
        }
    }

    /// `SORT ... STORE`: replace `key` with a list of `elements`, which must
    /// not be empty, with no expiry. As any new list, it wakes the clients
    /// blocked on the key.
    pub fn sort_store(&self, key: &str, elements: Vec<String>) {
        let list: ListRecord = elements.into_iter().collect();
        self.restore(key, Value::List(Arc::new(list)), None, None);
    }
}
