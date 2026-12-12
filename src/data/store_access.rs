//! Closure-based mutators that centralize expiry, wrong-type bail,
//! value-type destructuring, and watcher notification for `Store` value
//! variants.

use std::sync::Arc;

use anyhow::{bail, Result};

use crate::types::RedisError;

use super::db::{Entry, ExpiryMode, Store, Value};
use super::list::ListRecord;
use super::notify::Classes;
use super::sorted_set::SortedSetRecord;
use super::stream::StreamRecord;

/// A keyspace event a write reports, with its class.
pub(super) type Event = (Classes, &'static str);

/// Maps a `Value` variant to the inner value type it holds.
pub(super) trait ValueVariant: Sized {
    fn default_entry() -> Entry;
    /// The inner value, for writing. A container that a snapshot still
    /// shares is cloned first, so the snapshot keeps the old one.
    fn from_value_mut(r: &mut Value) -> Result<&mut Self>;
    /// Whether the key should be deleted, as Redis deletes an emptied
    /// list or sorted set. Streams and strings are never deleted this way.
    fn is_empty(&self) -> bool {
        false
    }
}

impl ValueVariant for ListRecord {
    fn default_entry() -> Entry {
        Entry::new(Value::List(Arc::default()), None)
    }
    fn from_value_mut(r: &mut Value) -> Result<&mut Self> {
        match r {
            Value::List(list) => Ok(Arc::make_mut(list)),
            _ => bail!(RedisError::WrongType),
        }
    }
    fn is_empty(&self) -> bool {
        ListRecord::is_empty(self)
    }
}

impl ValueVariant for SortedSetRecord {
    fn default_entry() -> Entry {
        Entry::new_sorted_set()
    }
    fn from_value_mut(r: &mut Value) -> Result<&mut Self> {
        match r {
            Value::SortedSet(s) => Ok(Arc::make_mut(s)),
            _ => bail!(RedisError::WrongType),
        }
    }
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl ValueVariant for Arc<[u8]> {
    fn default_entry() -> Entry {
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
    fn default_entry() -> Entry {
        Entry::new_stream()
    }
    fn from_value_mut(r: &mut Value) -> Result<&mut Self> {
        match r {
            Value::Stream(s) => Ok(Arc::make_mut(s)),
            _ => bail!(RedisError::WrongType),
        }
    }
}

impl Store {
    /// Run `f` against the value at `key`, creating a default entry if it
    /// is absent or expired. If `f` fails, a created entry is removed again.
    /// The closure returns `(result, changed)`; watchers fire when `changed`
    /// or when an expired entry was dropped (see [`Store::take_list_effects`]).
    /// A key created reports `new`, then `event`, if any, when `changed`.
    pub(super) fn with_value_mut<T: ValueVariant, R>(
        &self,
        key: &[u8],
        event: Option<Event>,
        f: impl FnOnce(&mut T) -> Result<(R, bool)>,
    ) -> Result<R> {
        let mut entries = self.entries.borrow_mut();
        let (entry, inserted) = entries.get_or_insert_with(key, T::default_entry);
        let expired = !inserted && self.expired(entry);
        let mut was_blessed = false;
        if expired {
            let old = std::mem::replace(entry, T::default_entry());
            was_blessed = old.no_evict;
            self.free_value(old.value);
        }
        let created = inserted || expired;
        if created {
            self.stamp_new(entry);
        } else {
            self.accessed(entry);
        }
        let outcome = T::from_value_mut(&mut entry.value).and_then(f);
        if outcome.is_err() && created {
            entries.remove(key);
        } else if was_blessed {
            // As Redis deletes an expired key before it adds the new one,
            // the new one is not blessed.
            entries.unbless_replaced(key);
        }
        drop(entries);
        if expired {
            self.expired_dropped(key);
        }
        let (result, changed) = outcome?;
        if created {
            self.notify(Classes::NEW, "new", key);
        }
        if changed {
            self.notify_watchers(key);
            if let Some((class, name)) = event {
                self.notify(class, name, key);
            }
        }
        Ok(result)
    }

    /// Run `f` against the value at `key` only if it exists and has not
    /// expired; return `R::default()` otherwise. A list or sorted set that
    /// `f` empties is deleted. In `ExpiryMode::Drop`, an
    /// expired key is removed and its watchers notified. When `f` reports
    /// a change, `event`, if any, is reported, then `del` for a key it
    /// emptied, as Redis' commands report them.
    pub(super) fn with_value_get_mut<T: ValueVariant, R: Default>(
        &self,
        key: &[u8],
        event: Option<Event>,
        f: impl FnOnce(&mut T) -> Result<(R, bool)>,
    ) -> Result<R> {
        let (result, changed, emptied) = {
            let mut entries = self.entries.borrow_mut();
            let Some(entry) = entries.get_mut(key) else {
                return Ok(R::default());
            };
            self.accessed(entry);
            if self.expired(entry) {
                // Only a leader removes it; a replica waits for its `DEL`.
                if self.expiry_mode() == ExpiryMode::Drop {
                    let removed = entries.remove(key);
                    drop(entries);
                    if let Some(removed) = removed {
                        self.free_value(removed.value);
                    }
                    self.expired_dropped(key);
                }
                return Ok(R::default());
            }
            let target = T::from_value_mut(&mut entry.value)?;
            let (result, changed) = f(target)?;
            let emptied = target.is_empty();
            if emptied {
                entries.remove(key);
            }
            (result, changed, emptied)
        };
        if changed || emptied {
            self.notify_watchers(key);
        }
        if changed {
            if let Some((class, name)) = event {
                self.notify(class, name, key);
            }
        }
        if emptied {
            self.notify(Classes::GENERIC, "del", key);
        }
        Ok(result)
    }
}
