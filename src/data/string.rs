//! The `Store` operations behind the string commands. Each looks its key
//! up as Redis' `lookupKeyWrite` does, so a leader drops an expired key
//! first and propagates its `DEL` (see [`Store::take_list_effects`]).
//!
//! Parts are ported from Redis' `util.c`:
//! Copyright (c) 2009-current Redis Ltd., 2012 Twitter, Inc.
//! BSD licence: see `THIRD_PARTY_NOTICES.md`.

use std::{sync::Arc, time::SystemTime};

use anyhow::{anyhow, bail, Result};

use crate::types::RedisError;

use super::db::{self, Entry, Store, Value};
use super::list;
use super::notify::Classes;
use super::stream;

/// What writing a string does to its key's time to live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ttl {
    /// The key no longer expires.
    Clear,
    /// The key keeps the expiry it had, if it existed.
    Keep,
    /// The key expires then.
    At(SystemTime),
}

/// Redis' error for a string that would pass `proto-max-bulk-len`.
pub const TOO_LONG: &str = "ERR string exceeds maximum allowed size (proto-max-bulk-len)";

/// The length a string has after writing `added` bytes at `offset`, or
/// an error if it would pass `max_len`, as Redis' `checkStringLength`.
/// Without a limit, as for writes from the leader or the AOF, only a
/// length no allocation can hold is an error.
fn check_length(offset: usize, added: usize, max_len: Option<usize>) -> Result<usize> {
    let max = max_len.unwrap_or(isize::MAX.unsigned_abs());
    match offset.checked_add(added) {
        Some(total) if total <= max => Ok(total),
        _ => bail!(TOO_LONG),
    }
}

/// An empty buffer for a string of `len` bytes, or an error if it cannot
/// be allocated, so a write from the AOF or the leader fails instead of
/// stopping the server. The error names the allocation, which Redis would
/// abort on, so a skipped replayed write is not read as a length limit.
fn buffer(len: usize) -> Result<Vec<u8>> {
    let mut value = Vec::new();
    value
        .try_reserve_exact(len)
        .map_err(|_| anyhow!("ERR out of memory allocating {len} bytes for a string"))?;
    Ok(value)
}

/// What a key held when a write looked it up.
#[derive(Debug)]
pub enum Current {
    Missing,
    String(Arc<[u8]>),
    /// A value of another type.
    Other,
}

/// The decimal integer in `value`, as Redis' `string2ll` reads it.
fn integer(value: &[u8]) -> Option<i64> {
    std::str::from_utf8(value).ok().and_then(stream::string2ll)
}

impl Store {
    /// The string at `key`, or `None` if it is missing.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds another type.
    pub fn get_string(&self, key: &[u8]) -> Result<Option<Arc<[u8]>>> {
        self.with_string(key, |value| value.map(Arc::clone))
    }

    /// Look `key` up for a write, as Redis' `lookupKeyWrite`: a leader
    /// drops it if it has expired, and a key found counts as accessed for
    /// `OBJECT IDLETIME`, even if the write then declines. A write that
    /// decides on what this returns then stores with
    /// [`Store::store_string`], which does not look again, so the key
    /// cannot expire between the two.
    pub fn current(&self, key: &[u8]) -> Current {
        let Some(entry) = self.live(key) else {
            return Current::Missing;
        };
        match &entry.value {
            Value::String(value) => Current::String(Arc::clone(value)),
            _ => Current::Other,
        }
    }

    /// [`Store::current`] without taking the value.
    pub fn is_held(&self, key: &[u8]) -> bool {
        self.live(key).is_some()
    }

    /// Count a second lookup of `key`, as Redis makes when a write looks a
    /// key up once to decide and again to store: an access for its LRU or
    /// LFU clock, which expires nothing, so a key the write itself just
    /// stored with an expiry already past is not dropped.
    pub fn looked_up_again(&self, key: &[u8]) {
        if let Some(entry) = self.entries.borrow().get(key) {
            self.accessed(entry);
        }
    }

    /// Store `value` at `key`, replacing whatever it held, with its time
    /// to live as `ttl` says.
    pub fn set_string(&self, key: &[u8], value: Arc<[u8]>, ttl: Ttl) {
        // As Redis' `setKey`, which looks the key up first.
        self.current(key);
        self.store_string(key, value, ttl);
    }

    /// `DEBUG POPULATE`: add `count` keys named `prefix:<n>` holding
    /// `value:<n>`, each cut or zero-padded to `size` bytes if `size` is
    /// not 0, as Redis does. A key that exists is left as it is, and a name
    /// is cut to 127 bytes, as Redis' buffer cuts it. The prefix ends at
    /// its first NUL, as Redis formats it as a C string.
    pub fn populate(&self, count: u64, prefix: &[u8], size: usize) {
        let prefix = prefix.split(|&b| b == 0).next().unwrap_or_default();
        // Only these bytes can reach a name.
        let prefix = &prefix[..prefix.len().min(127)];
        for n in 0..count {
            let mut name = prefix.to_vec();
            name.extend_from_slice(format!(":{n}").as_bytes());
            name.truncate(127);
            let key = &name[..];
            self.expire_if_needed(key);
            if self.object_exists(key) {
                continue;
            }
            let mut value = format!("value:{n}").into_bytes();
            if size != 0 {
                value.resize(size, 0);
            }
            self.store_string(key, value.into(), Ttl::Clear);
            self.notify(Classes::NEW, "new", key);
        }
    }

    /// [`Store::set_string`] for a write that has already looked the key
    /// up with [`Store::current`]. With `Ttl::Keep`, the key keeps the
    /// expiry it had then, even one that has passed since. Returns the type
    /// of the value it replaced, if any, for the caller to report the
    /// write as its command does (see [`Store::notify_stored`]).
    pub fn store_string(&self, key: &[u8], value: Arc<[u8]>, ttl: Ttl) -> Option<&'static str> {
        self.replace_string(key, value, ttl).0
    }

    /// Returns the string it replaced, for the caller to drop where it likes.
    pub fn replace_string(
        &self,
        key: &[u8],
        value: Arc<[u8]>,
        ttl: Ttl,
    ) -> (Option<&'static str>, Option<Arc<[u8]>>) {
        match self.put_string(key, value, ttl, false) {
            None => (None, None),
            Some(Value::String(old)) => (Some("string"), Some(old)),
            Some(old) => {
                let replaced = old.type_name();
                self.free_value(old);
                (Some(replaced), None)
            }
        }
    }

    /// `raw` keeps Redis' `raw` encoding, as `APPEND` and `SETRANGE` do.
    fn put_string(&self, key: &[u8], value: Arc<[u8]>, ttl: Ttl, raw: bool) -> Option<Value> {
        let mut entries = self.entries.borrow_mut();
        let expiry = match ttl {
            Ttl::Clear => None,
            Ttl::Keep => entries.get(key).and_then(|entry| entry.expiry),
            Ttl::At(time) => Some(db::unix_millis(time)),
        };
        let mut entry = Entry::with_expiry(Value::String(value), expiry);
        entry.raw = raw;
        self.stamp_replacing(&entry, || entries.get(key).map(Entry::lru));
        let old = entries.put(key, entry);
        drop(entries);
        // `KEEPTTL` keeps an expiry rather than give one, as in Redis.
        if matches!(ttl, Ttl::At(_)) {
            self.expiry_given(key);
        }
        self.notify_watchers(key);
        self.dirtied(1);
        old.map(|old| old.value)
    }

    /// `INCRBY`: add `delta` to the integer at `key`, which counts as 0 if
    /// missing, and return the result. The key keeps its expiry.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds another type, `InvalidInteger`
    /// if its value is not an integer, and an error if the sum overflows.
    pub fn incr_by(&self, key: &[u8], delta: i64) -> Result<i64> {
        self.add(key, delta, integer)
    }

    /// [`Store::incr_by`] for a write from the AOF or the leader. Older
    /// versions read the value with `str::parse`, so took `+1` or `01`
    /// for integers, and logged an `INCR` of such a value.
    ///
    /// # Errors
    /// As [`Store::incr_by`].
    pub fn replay_incr_by(&self, key: &[u8], delta: i64) -> Result<i64> {
        self.add(key, delta, |value| {
            integer(value).or_else(|| std::str::from_utf8(value).ok()?.parse().ok())
        })
    }

    fn add(&self, key: &[u8], delta: i64, parse: impl Fn(&[u8]) -> Option<i64>) -> Result<i64> {
        let n = self.with_value_mut(
            key,
            Some((Classes::STRING, "incrby")),
            |value: &mut Arc<[u8]>| {
                let n = parse(value).ok_or(RedisError::InvalidInteger)?;
                let n = n
                    .checked_add(delta)
                    .ok_or_else(|| anyhow!("ERR increment or decrement would overflow"))?;
                *value = Arc::from(itoa::Buffer::new().format(n).as_bytes());
                Ok((n, true))
            },
        )?;
        // As Redis, which stores the sum as a new integer string.
        if let Some(entry) = self.entries.borrow_mut().get_mut(key) {
            entry.raw = false;
        }
        self.dirtied(1);
        Ok(n)
    }

    /// `APPEND`: add `tail` to the end of the string at `key`, creating it
    /// if missing, and return its new length. The key keeps its expiry.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds another type, and an error if
    /// the string would be longer than `max_len`.
    pub fn append(&self, key: &[u8], tail: &[u8], max_len: Option<usize>) -> Result<usize> {
        let current = match self.current(key) {
            Current::String(current) => current,
            Current::Other => bail!(RedisError::WrongType),
            Current::Missing => {
                // Redis checks only a string that grows.
                self.store_string(key, Arc::from(tail), Ttl::Clear);
                self.notify(Classes::NEW, "new", key);
                self.notify(Classes::STRING, "append", key);
                return Ok(tail.len());
            }
        };
        let total = check_length(current.len(), tail.len(), max_len)?;
        let mut value = buffer(total)?;
        value.extend_from_slice(&current);
        value.extend_from_slice(tail);
        self.put_string(key, value.into(), Ttl::Keep, true);
        self.notify(Classes::STRING, "append", key);
        Ok(total)
    }

    /// `SETRANGE`: write `bytes` into the string at `key` from `offset`,
    /// padding it with zero bytes as needed, and return its new length. An
    /// empty `bytes` writes nothing, and a missing key stays missing. The
    /// key keeps its expiry.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds another type, and an error if
    /// the string would be longer than `max_len`.
    pub fn set_range(
        &self,
        key: &[u8],
        offset: usize,
        bytes: &[u8],
        max_len: Option<usize>,
    ) -> Result<usize> {
        let current = match self.current(key) {
            Current::String(current) => Some(current),
            Current::Other => bail!(RedisError::WrongType),
            Current::Missing => None,
        };
        let current_len = current.as_ref().map_or(0, |value| value.len());
        if bytes.is_empty() {
            return Ok(current_len);
        }
        let end = check_length(offset, bytes.len(), max_len)?;
        let mut value = buffer(end.max(current_len))?;
        if let Some(current) = &current {
            value.extend_from_slice(current);
        }
        if value.len() < end {
            value.resize(end, 0);
        }
        value[offset..end].copy_from_slice(bytes);
        let len = value.len();
        let ttl = if current.is_some() {
            Ttl::Keep
        } else {
            Ttl::Clear
        };
        // As Redis, which makes a new string `raw` too.
        self.put_string(key, value.into(), ttl, true);
        if current.is_none() {
            self.notify(Classes::NEW, "new", key);
        }
        self.notify(Classes::STRING, "setrange", key);
        Ok(len)
    }
}

/// The most bytes Redis' `int` encoding holds: no longer string spells an
/// `i64`.
const INT_ENCODING_MAX: usize = 20;

/// The most bytes Redis' `embstr` encoding holds (`OBJ_ENCODING_EMBSTR_SIZE_LIMIT`).
const EMBSTR_MAX: usize = 44;

/// What Redis' `kvobjSet` counts to embed a string with its key: the
/// object header, the key's and the value's string headers and NULs, which
/// must fit in a cache line with the key and value bytes.
const EMBSTR_OVERHEAD: usize = 16 + 1 + 2 + 4;

impl Entry {
    /// Redis' encoding of the string at `key`: `int` if it spells an
    /// integer, else `embstr` if it fits one cache line with its key, as
    /// Redis' `tryObjectEncoding` and `kvobjSet` decide, else `raw`. A
    /// string Redis made `raw` stays so (see [`Entry::raw`]).
    pub(super) fn string_encoding(&self, key: &[u8]) -> &'static str {
        let Value::String(value) = &self.value else {
            return "";
        };
        if self.raw {
            "raw"
        } else if value.len() <= INT_ENCODING_MAX && list::as_integer(value).is_some() {
            "int"
        } else if value.len() <= EMBSTR_MAX && EMBSTR_OVERHEAD + key.len() + value.len() <= 64 {
            "embstr"
        } else {
            "raw"
        }
    }
}

impl Store {
    /// Bring the entries for `keys`, and the counters of the strings they
    /// hold, into cache before a batch that uses them runs. The lookups here are
    /// independent, so the CPU overlaps their memory accesses; done one
    /// command at a time, each miss would wait for the last.
    pub fn prefetch_strings<'a>(&self, keys: impl IntoIterator<Item = &'a [u8]>) {
        let entries = self.entries.borrow();
        let places: smallvec::SmallVec<[_; 16]> = keys
            .into_iter()
            .map(|key| (entries.prefetch_shard(key), key))
            .collect();
        for (place, _) in &places {
            place.prefetch_entry();
        }
        for (place, key) in places {
            if let Some(Entry {
                value: Value::String(value),
                ..
            }) = place.get(key)
            {
                // Even a read writes: it takes the value's reference count.
                prefetch_for_write(Arc::as_ptr(value).cast::<u8>());
            }
        }
    }

    /// Run `f` on the string at `key`, or on `None` if the key is missing.
    /// `f` must not touch the store.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds another type.
    pub fn with_string<R>(&self, key: &[u8], f: impl FnOnce(Option<&Arc<[u8]>>) -> R) -> Result<R> {
        let Some(entry) = self.read(key) else {
            return Ok(f(None));
        };
        match &entry.value {
            Value::String(rec) => Ok(f(Some(rec))),
            _ => bail!(RedisError::WrongType),
        }
    }

    pub fn set(&self, key: &[u8], value: Arc<[u8]>, expiry: Option<SystemTime>) {
        self.notify_watchers(key);
        self.dirtied(1);
        if expiry.is_some() {
            self.expiry_given(key);
        }
        let entry = Entry::new(Value::String(value), expiry);
        let mut entries = self.entries.borrow_mut();
        // No lookup came before, so this is the access.
        self.stamp_replacing(&entry, || {
            entries.get(key).map(|old| {
                self.accessed(old);
                old.lru()
            })
        });
        let old = entries.put(key, entry);
        drop(entries);
        if let Some(old) = old {
            self.free_value(old.value);
        }
    }
}

/// Hint that the cache line holding an `Arc`'s reference counts, just
/// before its data at `data`, will be written soon.
#[inline]
fn prefetch_for_write(data: *const u8) {
    // The counts are the two words before the data.
    let counts = data.wrapping_sub(2 * std::mem::size_of::<usize>());
    #[cfg(target_arch = "aarch64")]
    // SAFETY: a prefetch is a hint: it never faults or changes memory.
    unsafe {
        std::arch::asm!("prfm pstl1keep, [{0}]", in(reg) counts, options(nostack, preserves_flags, readonly));
    }
    #[cfg(target_arch = "x86_64")]
    // SAFETY: as above.
    unsafe {
        std::arch::x86_64::_mm_prefetch(counts.cast::<i8>(), std::arch::x86_64::_MM_HINT_T0);
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    let _ = counts;
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// A write's lookup counts as an access even when the write then
    /// declines, as `SET ... NX` does on a live key.
    #[test]
    fn a_write_lookup_counts_as_an_access() {
        let store = Store::default();
        store.set(b"k", Arc::from(&b"v"[..]), None);
        let earlier = store.lru_clock().wrapping_sub(5) & Store::LRU_CLOCK_MAX;
        store.entries.borrow()[b"k"].touch(earlier);
        assert_eq!(store.object_idletime(b"k"), Some(5));
        assert!(matches!(store.current(b"k"), Current::String(_)));
        assert_eq!(store.object_idletime(b"k"), Some(0));
    }

    fn string(store: &Store, key: &[u8]) -> Option<Vec<u8>> {
        store.get_string(key).unwrap().map(|value| value.to_vec())
    }

    fn expiry(store: &Store, key: &[u8]) -> Option<u64> {
        store
            .entries
            .borrow()
            .get(key)
            .and_then(|entry| entry.expiry)
            .map(std::num::NonZeroU64::get)
    }

    #[test]
    fn set_string_clears_keeps_or_sets_the_ttl() {
        let store = Store::default();
        let later = SystemTime::now() + Duration::from_secs(100);
        store.set_string(b"k", Arc::from(&b"a"[..]), Ttl::At(later));
        let at = expiry(&store, b"k");
        assert!(at.is_some());
        store.set_string(b"k", Arc::from(&b"b"[..]), Ttl::Keep);
        assert_eq!(expiry(&store, b"k"), at);
        assert_eq!(string(&store, b"k").as_deref(), Some(&b"b"[..]));
        store.set_string(b"k", Arc::from(&b"c"[..]), Ttl::Clear);
        assert_eq!(expiry(&store, b"k"), None);
        // Keeping the TTL of a missing key leaves it without one.
        store.set_string(b"new", Arc::from(&b"d"[..]), Ttl::Keep);
        assert_eq!(expiry(&store, b"new"), None);
    }

    #[test]
    fn set_string_with_keep_does_not_keep_an_expired_ttl() {
        let store = Store::default();
        let past = SystemTime::now() - Duration::from_secs(1);
        store.set(b"k", Arc::from(&b"a"[..]), Some(past));
        store.set_string(b"k", Arc::from(&b"b"[..]), Ttl::Keep);
        assert_eq!(expiry(&store, b"k"), None);
        assert_eq!(string(&store, b"k").as_deref(), Some(&b"b"[..]));
    }

    #[test]
    fn incr_by_reads_integers_as_redis_does() {
        let store = Store::default();
        assert_eq!(store.incr_by(b"n", 5).unwrap(), 5);
        assert_eq!(store.incr_by(b"n", -7).unwrap(), -2);
        for value in ["+1", "01", " 1", "1.0", "", "-0"] {
            store.set(b"s", Arc::from(value.as_bytes()), None);
            let error = store.incr_by(b"s", 1).unwrap_err();
            assert_eq!(
                error.to_string(),
                "ERR value is not an integer or out of range",
                "{value:?}"
            );
        }
        store.set(b"max", Arc::from(&b"9223372036854775807"[..]), None);
        assert_eq!(
            store.incr_by(b"max", 1).unwrap_err().to_string(),
            "ERR increment or decrement would overflow"
        );
        assert_eq!(
            string(&store, b"max").as_deref(),
            Some(&b"9223372036854775807"[..])
        );
    }

    #[test]
    fn replay_incr_by_reads_what_older_versions_logged() {
        let store = Store::default();
        for (value, sum) in [("01", 2), ("+1", 2), ("-01", 0), ("7", 8)] {
            store.set(b"s", Arc::from(value.as_bytes()), None);
            assert_eq!(store.replay_incr_by(b"s", 1).unwrap(), sum, "{value:?}");
        }
        store.set(b"s", Arc::from(&b" 1"[..]), None);
        assert!(store.replay_incr_by(b"s", 1).is_err());
    }

    /// Replay has no length limit, but a length no allocation can hold is
    /// still an error rather than a panic.
    #[test]
    fn writes_without_a_limit_refuse_lengths_no_allocation_holds() {
        let store = Store::default();
        let huge = isize::MAX.unsigned_abs();
        assert!(store.set_range(b"k", huge, b"x", None).is_err());
        assert!(store.set_range(b"k", usize::MAX, b"x", None).is_err());
        #[cfg(target_pointer_width = "64")]
        assert!(store.set_range(b"k", 1 << 62, b"x", None).is_err());
        assert!(string(&store, b"k").is_none());
    }

    #[test]
    fn incr_by_keeps_the_ttl() {
        let store = Store::default();
        let later = SystemTime::now() + Duration::from_secs(100);
        store.set(b"n", Arc::from(&b"1"[..]), Some(later));
        let at = expiry(&store, b"n");
        store.incr_by(b"n", 1).unwrap();
        assert_eq!(expiry(&store, b"n"), at);
    }

    #[test]
    fn append_creates_or_extends_and_keeps_the_ttl() {
        let store = Store::default();
        assert_eq!(store.append(b"k", b"ab", None).unwrap(), 2);
        let later = SystemTime::now() + Duration::from_secs(100);
        store.set(b"k", Arc::from(&b"ab"[..]), Some(later));
        let at = expiry(&store, b"k");
        assert_eq!(store.append(b"k", b"cd", None).unwrap(), 4);
        assert_eq!(string(&store, b"k").as_deref(), Some(&b"abcd"[..]));
        assert_eq!(expiry(&store, b"k"), at);
        assert_eq!(
            store.append(b"k", b"e", Some(4)).unwrap_err().to_string(),
            TOO_LONG
        );
        assert_eq!(store.append(b"k", b"", Some(4)).unwrap(), 4);
    }

    #[test]
    fn set_range_pads_with_zeros() {
        let store = Store::default();
        assert_eq!(store.set_range(b"k", 3, b"", None).unwrap(), 0);
        assert!(string(&store, b"k").is_none());
        assert_eq!(store.set_range(b"k", 2, b"ab", None).unwrap(), 4);
        assert_eq!(string(&store, b"k").as_deref(), Some(&b"\0\0ab"[..]));
        assert_eq!(store.set_range(b"k", 1, b"x", None).unwrap(), 4);
        assert_eq!(string(&store, b"k").as_deref(), Some(&b"\0xab"[..]));
        assert_eq!(store.set_range(b"k", 9, b"", None).unwrap(), 4);
        assert_eq!(
            store
                .set_range(b"k", 4, b"z", Some(4))
                .unwrap_err()
                .to_string(),
            TOO_LONG
        );
        assert_eq!(store.set_range(b"k", 3, b"z", Some(4)).unwrap(), 4);
    }

    #[test]
    fn writes_to_other_types_fail() {
        let store = Store::default();
        store.rpush(b"l", &["a"]).unwrap();
        for result in [
            store.incr_by(b"l", 1).map(|_| ()),
            store.append(b"l", b"x", None).map(|_| ()),
            store.set_range(b"l", 0, b"x", None).map(|_| ()),
            store.get_string(b"l").map(|_| ()),
        ] {
            assert_eq!(
                result.unwrap_err().to_string(),
                RedisError::WrongType.to_string()
            );
        }
    }

    #[test]
    fn with_string_rejects_other_types() {
        let store = Store::default();
        store.rpush(b"list", &["a"]).unwrap();
        let err = store.with_string(b"list", |_| ()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "WRONGTYPE Operation against a key holding the wrong kind of value"
        );
        assert!(store.with_string(b"missing", |rec| rec.is_none()).unwrap());
    }
}
