//! A key of the keyspace, which may be any bytes, as in Redis.

use std::{
    borrow::Borrow,
    cmp::Ordering,
    fmt,
    hash::{Hash, Hasher},
    ops::Deref,
};

/// The most bytes a key holds inline.
const INLINE: usize = 22;

/// A key, which may be any bytes. Keys of up to 22 bytes live inline, in
/// the map bucket, so a lookup compares them without chasing a pointer to
/// a separate heap allocation; longer ones are on the heap.
///
/// It hashes, compares and orders as its bytes do, so a map of keys is
/// looked up by `&[u8]`.
#[derive(Clone)]
pub struct Key(Repr);

#[derive(Clone)]
enum Repr {
    Inline { len: u8, bytes: [u8; INLINE] },
    Heap(Box<[u8]>),
}

impl Key {
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        match &self.0 {
            Repr::Inline { len, bytes } => &bytes[..usize::from(*len)],
            Repr::Heap(bytes) => bytes,
        }
    }
}

impl From<&[u8]> for Key {
    fn from(bytes: &[u8]) -> Self {
        if bytes.len() <= INLINE {
            let mut inline = [0; INLINE];
            inline[..bytes.len()].copy_from_slice(bytes);
            Self(Repr::Inline {
                len: u8::try_from(bytes.len()).expect("an inline key is short"),
                bytes: inline,
            })
        } else {
            Self(Repr::Heap(bytes.into()))
        }
    }
}

impl From<Vec<u8>> for Key {
    fn from(bytes: Vec<u8>) -> Self {
        if bytes.len() <= INLINE {
            Self::from(&bytes[..])
        } else {
            Self(Repr::Heap(bytes.into_boxed_slice()))
        }
    }
}

impl From<&str> for Key {
    fn from(text: &str) -> Self {
        Self::from(text.as_bytes())
    }
}

impl From<String> for Key {
    fn from(text: String) -> Self {
        Self::from(text.into_bytes())
    }
}

impl From<Key> for Vec<u8> {
    fn from(key: Key) -> Self {
        match key.0 {
            Repr::Inline { .. } => key.as_bytes().to_vec(),
            Repr::Heap(bytes) => bytes.into_vec(),
        }
    }
}

impl Deref for Key {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl AsRef<[u8]> for Key {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl Borrow<[u8]> for Key {
    fn borrow(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl Hash for Key {
    // As `[u8]` hashes, so a lookup by `&[u8]` finds the key.
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_bytes().hash(state);
    }
}

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for Key {}

impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Key {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_bytes().cmp(other.as_bytes())
    }
}

impl PartialEq<[u8]> for Key {
    fn eq(&self, other: &[u8]) -> bool {
        self.as_bytes() == other
    }
}

impl PartialEq<str> for Key {
    fn eq(&self, other: &str) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl PartialEq<String> for Key {
    fn eq(&self, other: &String) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl PartialEq<&str> for Key {
    fn eq(&self, other: &&str) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "\"{}\"", self.as_bytes().escape_ascii())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{hash_map::RandomState, HashSet};

    use super::*;

    #[test]
    fn a_key_is_as_small_as_a_string() {
        assert_eq!(size_of::<Key>(), 24);
    }

    #[test]
    fn keys_hold_any_bytes_inline_or_not() {
        for len in [0, 1, INLINE, INLINE + 1, 100] {
            let bytes: Vec<u8> = (0..len).map(|i| 0xff - u8::try_from(i).unwrap()).collect();
            assert_eq!(Key::from(&bytes[..]).as_bytes(), &bytes[..]);
            assert_eq!(Key::from(bytes.clone()).as_bytes(), &bytes[..]);
        }
    }

    #[test]
    fn keys_are_found_by_their_bytes() {
        let set: HashSet<Key, RandomState> = [&b"\xff"[..], b"a", &[b'x'; 40]]
            .into_iter()
            .map(Key::from)
            .collect();
        assert!(set.contains(&b"\xff"[..]));
        assert!(set.contains(&[b'x'; 40][..]));
        assert!(!set.contains(&b"\xfe"[..]));
    }

    #[test]
    fn keys_order_as_their_bytes() {
        let mut keys: Vec<Key> = [&b"b"[..], b"\xff", b"a", &[b'a'; 30]]
            .into_iter()
            .map(Key::from)
            .collect();
        keys.sort();
        let sorted: Vec<&[u8]> = keys.iter().map(Key::as_bytes).collect();
        assert_eq!(sorted, [&b"a"[..], &[b'a'; 30], b"b", b"\xff"]);
    }
}
