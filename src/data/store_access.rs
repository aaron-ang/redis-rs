//! Closure-based mutators that centralize expiry, wrong-type bail,
//! value-type destructuring, and watcher notification for `Store` value
//! variants.

use std::{
    collections::{hash_map::Entry as Slot, VecDeque},
    sync::Arc,
};

use anyhow::{bail, Result};

use crate::types::RedisError;

use super::db::{Entry, Key, Store, Value};
use super::sorted_set::SortedSetRecord;
use super::stream::StreamRecord;

/// Maps a `Value` variant to the inner value type it holds.
pub(super) trait ValueVariant: Sized {
    fn default_entry(key: &str) -> Entry;
    fn from_value_mut(r: &mut Value) -> Result<&mut Self>;
}

impl ValueVariant for VecDeque<String> {
    fn default_entry(_key: &str) -> Entry {
        Entry::new(Value::List(VecDeque::new()), None)
    }
    fn from_value_mut(r: &mut Value) -> Result<&mut Self> {
        match r {
            Value::List(list) => Ok(list),
            _ => bail!(RedisError::WrongType),
        }
    }
}

impl ValueVariant for SortedSetRecord {
    fn default_entry(_key: &str) -> Entry {
        Entry::new_sorted_set()
    }
    fn from_value_mut(r: &mut Value) -> Result<&mut Self> {
        match r {
            Value::SortedSet(s) => Ok(s.as_mut()),
            _ => bail!(RedisError::WrongType),
        }
    }
}

impl ValueVariant for Arc<[u8]> {
    fn default_entry(_key: &str) -> Entry {
        Entry::new(Value::String(Arc::from(&b"0"[..])), None)
    }
    fn from_value_mut(r: &mut Value) -> Result<&mut Self> {
        match r {
            Value::String(s) => Ok(s),
            _ => bail!(RedisError::WrongType),
        }
    }
}

impl ValueVariant for StreamRecord {
    fn default_entry(key: &str) -> Entry {
        Entry::new_stream(key)
    }
    fn from_value_mut(r: &mut Value) -> Result<&mut Self> {
        match r {
            Value::Stream(s) => Ok(s.as_mut()),
            _ => bail!(RedisError::WrongType),
        }
    }
}

impl Store {
    /// Run `f` against the value at `key`, creating a default entry if it
    /// is absent or expired. If `f` fails, a created entry is removed again.
    /// The closure returns `(result, changed)`; watchers fire when `changed`
    /// or when an expired entry was dropped.
    pub(super) fn with_value_mut<T: ValueVariant, R>(
        &self,
        key: &str,
        f: impl FnOnce(&mut T) -> Result<(R, bool)>,
    ) -> Result<R> {
        let (result, changed) = {
            let mut entries = self.entries.borrow_mut();
            let (entry, created, expired) = match entries.entry(Key::from(key)) {
                Slot::Occupied(slot) => {
                    let entry = slot.into_mut();
                    let expired = entry.is_expired();
                    if expired {
                        *entry = T::default_entry(key);
                    }
                    (entry, expired, expired)
                }
                Slot::Vacant(slot) => (slot.insert(T::default_entry(key)), true, false),
            };
            match T::from_value_mut(&mut entry.value).and_then(f) {
                Ok((result, changed)) => (result, changed || expired),
                Err(e) => {
                    if created {
                        entries.remove(key);
                    }
                    drop(entries);
                    if expired {
                        self.notify_watchers(key);
                    }
                    return Err(e);
                }
            }
        };
        if changed {
            self.notify_watchers(key);
        }
        Ok(result)
    }

    /// Run `f` against the value at `key` only if it exists and has not
    /// expired, removing it and notifying watchers if it has; return
    /// `R::default()` otherwise.
    pub(super) fn with_value_get_mut<T: ValueVariant, R: Default>(
        &self,
        key: &str,
        f: impl FnOnce(&mut T) -> Result<(R, bool)>,
    ) -> Result<R> {
        let (result, changed) = {
            let mut entries = self.entries.borrow_mut();
            let Some(entry) = entries.get_mut(key) else {
                return Ok(R::default());
            };
            if entry.is_expired() {
                entries.remove(key);
                drop(entries);
                self.notify_watchers(key);
                return Ok(R::default());
            }
            let target = T::from_value_mut(&mut entry.value)?;
            f(target)?
        };
        if changed {
            self.notify_watchers(key);
        }
        Ok(result)
    }
}
