//! What `MEMORY USAGE` reports for a key: the bytes Redis 8.12 would count
//! for it, from the encoding Redis would give it (see
//! [`Entry::string_encoding`], `ListRecord::encoding` and
//! `SortedSetRecord::encoding`), as Redis' `kvobjAllocSize` counts them.

use super::db::{Entry, Store, Value};

/// A key object's header, as Redis' `kvobj` and `kvBits`.
const OBJECT_HEADER: usize = 16 + 1;

/// A key's expiry, kept before its object.
const EXPIRY: usize = 8;

/// How long a key must be for Redis to make room for its expiry whether
/// or not it has one (`KEY_SIZE_TO_INCLUDE_EXPIRE_THRESHOLD`).
const KEY_WITH_EXPIRY_ROOM: usize = 128;

/// The bytes the allocator hands out for a request of `size` bytes, as
/// Redis' jemalloc does, built with an 8-byte quantum: multiples of 8 up
/// to 64, then four sizes for each doubling.
pub(super) fn size_class(size: usize) -> usize {
    if size <= 64 {
        return size.max(1).next_multiple_of(8);
    }
    let step = size.next_power_of_two() / 8;
    size.next_multiple_of(step)
}

/// The header of a Redis string of `len` bytes, as `sdsReqType` picks it.
fn sds_header(len: usize) -> usize {
    match len {
        0..32 => 1,
        32..=252 => 3,
        253..=65_531 => 5,
        _ if u64::try_from(len).is_ok_and(|n| n <= (1 << 32) - 10) => 9,
        _ => 17,
    }
}

/// The bytes of a Redis string of `len` bytes held in place, with its
/// header and NUL.
fn sds_size(len: usize) -> usize {
    sds_header(len) + len + 1
}

impl Store {
    /// What `MEMORY USAGE` reports for `key`, or `None` if it does not
    /// exist. `samples` bounds the members or entries a large sorted set or
    /// stream is estimated from, 0 for all of them, where Redis, which
    /// counts their allocations as it makes them, ignores it.
    pub fn memory_usage(&self, key: &[u8], samples: usize) -> Option<usize> {
        let entry = self.live_untouched(key)?;
        Some(entry_size(key, &entry, samples))
    }

    /// The bytes of this database's key table, apart from the keys and
    /// values, then of its table of shards: what `MEMORY STATS` reports as
    /// `overhead.hashtable.main` and `overhead.db.hashtable.lut`.
    pub fn table_overhead(&self) -> (usize, usize) {
        self.entries.borrow().table_bytes()
    }
}

/// What `MEMORY USAGE` reports for `entry` at `key` (see
/// [`Store::memory_usage`]).
pub(super) fn entry_size(key: &[u8], entry: &Entry, samples: usize) -> usize {
    let expiry = if entry.expiry.is_some() || key.len() >= KEY_WITH_EXPIRY_ROOM {
        EXPIRY
    } else {
        0
    };
    let object = OBJECT_HEADER + sds_size(key.len());
    match &entry.value {
        Value::String(value) => string_size(entry, key, value.len(), object + expiry),
        Value::List(list) => object + expiry + list.alloc_size(),
        Value::SortedSet(set) => object + expiry + set.alloc_size(samples),
        Value::Stream(stream) => object + expiry + stream.alloc_size(samples),
    }
}

/// The bytes of the string `entry` of `len` bytes at `key`, whose object
/// with its key and any expiry is `object` bytes. An embedded string shares
/// the object's allocation, expiry included.
fn string_size(entry: &Entry, key: &[u8], len: usize, object: usize) -> usize {
    match entry.string_encoding(key) {
        // The integer is held in the object's pointer.
        "int" => object,
        // The string fills what the allocator gives the object.
        "embstr" => size_class(object + 3 + len + 1),
        // A string made raw by a write grows in place, which takes a
        // header with room for its length, and the allocator's size.
        _ if entry.raw => object + size_class(sds_header(len).max(3) + len + 1),
        // As Redis' `sdsnewlen`: a short string has the smallest header and
        // is counted as asked for, a longer one as allocated.
        _ if len < 32 => object + sds_size(len),
        _ => object + size_class(sds_size(len)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn size_classes_are_jemalloc_s_with_an_8_byte_quantum() {
        let classes: Vec<usize> = [1, 8, 9, 29, 49, 64, 65, 81, 128, 129, 5006]
            .into_iter()
            .map(size_class)
            .collect();
        assert_eq!(classes, [8, 8, 16, 32, 56, 64, 80, 96, 128, 160, 5120]);
    }

    /// `sdsReqType` leaves room for the header and NUL in each type's range.
    #[test]
    fn sds_headers_switch_where_redis_does() {
        let headers: Vec<usize> = [31, 32, 252, 253, 65_531, 65_532]
            .into_iter()
            .map(sds_header)
            .collect();
        assert_eq!(headers, [1, 3, 3, 5, 5, 9]);
    }

    fn string_usage(key: &[u8], value: &str) -> Option<usize> {
        let store = Store::default();
        store.set(key, Arc::from(value.as_bytes()), None);
        store.memory_usage(key, 5)
    }

    /// The figures Redis 8.12 reports for the same keys.
    #[test]
    fn strings_count_as_redis_does() {
        assert_eq!(string_usage(b"s", "hello"), Some(32));
        assert_eq!(string_usage(b"n", "12345"), Some(20));
        assert_eq!(string_usage(b"big", &"x".repeat(77)), Some(118));
        assert_eq!(string_usage(b"e45", &"x".repeat(45)), Some(78));
        assert_eq!(string_usage(b"r", &"x".repeat(5000)), Some(5140));
        assert_eq!(string_usage("k".repeat(40).as_bytes(), "v"), Some(80));
        assert_eq!(string_usage("k".repeat(130).as_bytes(), "hello"), Some(166));
        assert_eq!(Store::default().memory_usage(b"missing", 5), None);
    }
}
