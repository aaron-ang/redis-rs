//! Closure-based mutators that centralize wrong-type bail, value-type
//! destructuring, and watcher notification for `Store` value variants.

use std::{collections::VecDeque, sync::Arc};

use anyhow::{bail, Result};

use crate::types::RedisError;

use super::db::{Entry, Key, Store, Value};
use super::sorted_set::SortedSetRecord;
use super::stream::StreamRecord;

/// Maps a `Value` variant to the inner value type it holds.
pub(super) trait ValueVariant: Sized {
    fn default_entry() -> Entry;
    fn from_value_mut(r: &mut Value) -> Result<&mut Self>;
}

impl ValueVariant for VecDeque<String> {
    fn default_entry() -> Entry {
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
    fn default_entry() -> Entry {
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

impl Store {
    /// Run `f` against the value at `key`, creating a default entry if absent.
    /// The closure returns `(result, changed)`; watchers fire only when `changed`.
    pub(super) fn with_value_mut<T: ValueVariant, R>(
        &self,
        key: &str,
        f: impl FnOnce(&mut T) -> Result<(R, bool)>,
    ) -> Result<R> {
        let (result, changed) = {
            let mut entries = self.entries.borrow_mut();
            let entry = entries
                .entry(Key::from(key))
                .or_insert_with(T::default_entry);
            let target = T::from_value_mut(&mut entry.value)?;
            f(target)?
        };
        if changed {
            self.notify_watchers(key);
        }
        Ok(result)
    }

    /// Run `f` against the value at `key` only if it exists; return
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
            let target = T::from_value_mut(&mut entry.value)?;
            f(target)?
        };
        if changed {
            self.notify_watchers(key);
        }
        Ok(result)
    }

    /// Run `f` against the stream at `key`. If the entry is expired or holds a
    /// different type, replace it with a fresh stream before invoking `f`.
    pub(super) fn with_stream_mut<R>(
        &self,
        key: &str,
        f: impl FnOnce(&mut StreamRecord) -> Result<(R, bool)>,
    ) -> Result<R> {
        let (result, changed) = {
            let mut entries = self.entries.borrow_mut();
            let entry = entries
                .entry(Key::from(key))
                .or_insert_with(|| Entry::new_stream(key));
            if entry.is_expired() || !matches!(entry.value, Value::Stream(_)) {
                *entry = Entry::new_stream(key);
            }
            let Value::Stream(stream) = &mut entry.value else {
                unreachable!("stream ensured above");
            };
            f(stream)?
        };
        if changed {
            self.notify_watchers(key);
        }
        Ok(result)
    }
}
