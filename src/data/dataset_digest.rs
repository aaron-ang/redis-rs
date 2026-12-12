//! The digests of `DEBUG DIGEST` and `DEBUG DIGEST-VALUE`, computed as
//! Redis' `debug.c` does, so a dataset here and the same dataset in Redis
//! give the same digest.
//!
//! The elements of an ordered value are mixed in (see [`mix`]), so the
//! order counts. Unordered ones, such as the keys of a database or the
//! members of a sorted set, are each digested on their own and xored in
//! (see [`xor`]), so it does not.

use sha1::{Digest, Sha1};

use crate::fpconv::fpconv_dtoa;

use super::db::{Entry, Value};

/// A SHA1 digest.
pub type Sha = [u8; 20];

/// Redis' object type numbers, which go into each value's digest.
const OBJ_STRING: u32 = 0;
const OBJ_LIST: u32 = 1;
const OBJ_ZSET: u32 = 3;
const OBJ_STREAM: u32 = 6;

/// Xor the SHA1 of `data` into `digest`, as Redis' `xorDigest`.
pub(super) fn xor(digest: &mut Sha, data: &[u8]) {
    let hash = Sha1::digest(data);
    for (byte, hashed) in digest.iter_mut().zip(hash) {
        *byte ^= hashed;
    }
}

/// Xor the SHA1 of `data` into `digest`, then replace `digest` with its
/// own SHA1, as Redis' `mixDigest`: what came before changes what follows.
pub(super) fn mix(digest: &mut Sha, data: &[u8]) {
    xor(digest, data);
    *digest = Sha1::digest(&digest[..]).into();
}

/// Mix the value of `entry` into `digest`, with its type and whether it
/// has an expiry, as Redis' `xorObjectDigest`. The key is not included.
pub(super) fn mix_value(digest: &mut Sha, entry: &Entry) {
    let kind = match &entry.value {
        Value::String(_) => OBJ_STRING,
        Value::List(_) => OBJ_LIST,
        Value::SortedSet(_) => OBJ_ZSET,
        Value::Stream(_) => OBJ_STREAM,
    };
    mix(digest, &kind.to_be_bytes());
    match &entry.value {
        Value::String(value) => mix(digest, value),
        Value::List(list) => {
            for element in list.iter() {
                mix(digest, element.as_bytes());
            }
        }
        Value::SortedSet(set) => {
            for (member, score) in set.entries() {
                let mut element = Sha::default();
                mix(&mut element, member.as_bytes());
                mix(&mut element, fpconv_dtoa(score).as_bytes());
                xor(digest, &element);
            }
        }
        Value::Stream(stream) => {
            for (id, fields) in stream.entries() {
                let (ms, seq) = id.parts();
                mix(digest, format!("{ms}.{seq}").as_bytes());
                for (field, value) in fields {
                    mix(digest, field.as_bytes());
                    mix(digest, value.as_bytes());
                }
            }
        }
    }
    if entry.expiry.is_some() {
        xor(digest, b"!!expire!!");
    }
}

/// `digest` in lowercase hex, as Redis replies with it.
#[must_use]
pub fn hex(digest: &Sha) -> String {
    use std::fmt::Write;
    digest
        .iter()
        .fold(String::with_capacity(40), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Mixing is ordered, xoring is not.
    #[test]
    fn mix_depends_on_order_and_xor_does_not() {
        let (mut ab, mut ba) = (Sha::default(), Sha::default());
        mix(&mut ab, b"a");
        mix(&mut ab, b"b");
        mix(&mut ba, b"b");
        mix(&mut ba, b"a");
        assert_ne!(ab, ba);
        let (mut ab, mut ba) = (Sha::default(), Sha::default());
        xor(&mut ab, b"a");
        xor(&mut ab, b"b");
        xor(&mut ba, b"b");
        xor(&mut ba, b"a");
        assert_eq!(ab, ba);
    }
}
