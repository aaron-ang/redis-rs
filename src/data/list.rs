//! A list stored in shared chunks, so that copying it on write (see
//! `ValueVariant::from_value_mut`) costs a pointer per chunk plus the one
//! chunk written, not the whole list, much as Redis's quicklist and fork's
//! per-page copy-on-write do.
//!
//! ```text
//! chunks      [ Arc  | Arc  | ... | Arc  | Arc  ]
//!                |      |            |      |
//!                v      v            v      v
//! elements    [ <= C ][  C  ] ... [  C  ][ <= C ]        C = CHUNK
//!                ^                          ^
//!          LPUSH, LPOP                    RPUSH
//! ```
//!
//! Only the chunks at the ends change size. Those between stay full, so the chunk
//! that holds an index is found by a division.
//!
//! Redis' own layout, a listpack or quicklist nodes, is only counted, in
//! `Encoding`, for `OBJECT ENCODING` and `MEMORY USAGE`.
//!
//! Parts are ported from Redis' `util.c`:
//! Copyright (c) 2009-current Redis Ltd., 2012 Twitter, Inc.
//! BSD licence: see `THIRD_PARTY_NOTICES.md`.

use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use anyhow::{bail, Result};

use crate::types::RedisError;

use super::db::{Store, Value};
use super::notify::Classes;

/// The most elements a chunk holds. A first write after a snapshot copies
/// a pointer per chunk and the elements of one chunk, so this balances the
/// two.
const CHUNK: usize = 128;

/// An element, which may be any bytes, as in Redis. Shared, so a copy
/// for a reply or a snapshot does not copy its bytes.
pub type Element = Arc<[u8]>;

type Chunk = VecDeque<Element>;

/// The bytes of a listpack Redis' default `list-max-listpack-size` of -2
/// allows: a list larger than this is a quicklist, and so is each node of
/// one.
const LISTPACK_MAX: usize = 8192;

/// The size from which an element pushed to a quicklist gets a plain node
/// of its own, or 0 for the default: larger than [`LISTPACK_MAX`]. Set by
/// `DEBUG QUICKLIST-PACKED-THRESHOLD`, for tests; process-wide, as in Redis.
static PACKED_THRESHOLD: AtomicUsize = AtomicUsize::new(0);

/// The largest packed threshold Redis takes: slightly below 4 GiB.
const PACKED_THRESHOLD_MAX: u64 = (1 << 32) - (1 << 20);

/// Set the packed threshold (see [`PACKED_THRESHOLD`]), as Redis'
/// `quicklistSetPackedThreshold`. Returns false, changing nothing, for a
/// size Redis refuses.
pub fn set_packed_threshold(size: u64) -> bool {
    match usize::try_from(size) {
        Ok(threshold) if size <= PACKED_THRESHOLD_MAX => {
            PACKED_THRESHOLD.store(threshold, Ordering::Relaxed);
            true
        }
        _ => false,
    }
}

/// Whether an element of `len` bytes goes in a plain node of its own, as
/// Redis' `isLargeElement` decides for the default fill of -2.
fn is_large(len: usize) -> bool {
    match PACKED_THRESHOLD.load(Ordering::Relaxed) {
        0 => len > LISTPACK_MAX,
        threshold => len >= threshold,
    }
}

/// A listpack's header and end marker.
pub(super) const LISTPACK_OVERHEAD: usize = 7;

/// The bytes Redis counts for a quicklist's own struct, as allocated.
const QUICKLIST_SIZE: usize = 48;

/// The bytes Redis counts for a `quicklistNode`, as allocated, apart from
/// its listpack.
const QUICKLIST_NODE_SIZE: usize = 40;

/// What Redis' quicklist adds to an element's length to guess what it
/// costs a node (`SIZE_ESTIMATE_OVERHEAD`).
const SIZE_ESTIMATE_OVERHEAD: usize = 8;

/// `text` as the integer it spells, if it spells one exactly as Redis'
/// `string2ll` reads it: an optional `-`, then digits with no leading zero
/// unless the number is 0 itself, at most 20 bytes, within an `i64`. Redis
/// stores such a string as an integer, in a listpack or as a string key's
/// `int` encoding. It allocates nothing, as lists call it on every push.
pub(super) fn as_integer(text: &[u8]) -> Option<i64> {
    if text.is_empty() || text.len() > 20 {
        return None;
    }
    let digits = text.strip_prefix(b"-").unwrap_or(text);
    let first = *digits.first()?;
    if !digits.iter().all(u8::is_ascii_digit)
        || (first == b'0' && (digits.len() > 1 || digits.len() < text.len()))
    {
        return None;
    }
    std::str::from_utf8(text).ok()?.parse().ok()
}

/// The bytes `element` takes in a listpack, as Redis' `lpInsert` encodes
/// it: as an integer if it reads as one, else as a string, then the
/// length of the two, backwards.
pub(super) fn listpack_entry_size(element: &[u8]) -> usize {
    match as_integer(element) {
        Some(n) => listpack_int_size(n),
        None => with_backlen(match element.len() {
            len @ 0..64 => 1 + len,
            len @ 64..4096 => 2 + len,
            len => 5 + len,
        }),
    }
}

/// The bytes the integer `n` takes in a listpack, as Redis'
/// `lpAppendInteger` encodes it.
pub(super) fn listpack_int_size(n: i64) -> usize {
    with_backlen(match n {
        0..=127 => 1,
        -4096..=4095 => 2,
        -32_768..=32_767 => 3,
        -8_388_608..=8_388_607 => 4,
        n if i32::try_from(n).is_ok() => 5,
        _ => 9,
    })
}

/// A listpack entry of `encoded` bytes, with its length after it,
/// backwards, as Redis' `lpEncodeBacklen` writes it.
fn with_backlen(encoded: usize) -> usize {
    let back = match encoded {
        0..=127 => 1,
        128..16_383 => 2,
        16_383..2_097_151 => 3,
        2_097_151..268_435_455 => 4,
        _ => 5,
    };
    encoded + back
}

/// How Redis would hold this list now, for `OBJECT ENCODING`. Redis
/// converts a listpack to a quicklist when a push would take it past
/// [`LISTPACK_MAX`], and back when a pop leaves a quicklist of one node
/// of at most half that, so the quicklist's nodes are followed too.
#[derive(Clone, Debug, PartialEq)]
enum Encoding {
    /// The listpack's bytes, without [`LISTPACK_OVERHEAD`].
    Listpack(usize),
    Quicklist(VecDeque<Node>),
}

impl Default for Encoding {
    fn default() -> Self {
        Encoding::Listpack(0)
    }
}

/// One node of a quicklist, as Redis' `quicklistNode`.
#[derive(Clone, Debug, PartialEq)]
struct Node {
    /// The bytes of its listpack, or of its one element if plain.
    bytes: usize,
    count: usize,
    /// Holds one element too large for a listpack, as is.
    plain: bool,
}

impl Node {
    fn packed(element: &[u8]) -> Self {
        Node {
            bytes: LISTPACK_OVERHEAD + listpack_entry_size(element),
            count: 1,
            plain: false,
        }
    }

    /// Whether Redis' `_quicklistNodeAllowInsert` lets `element` join it.
    fn takes(&self, element: &[u8]) -> bool {
        !self.plain
            && !is_large(element.len())
            && self.bytes + element.len() + SIZE_ESTIMATE_OVERHEAD <= LISTPACK_MAX
    }
}

impl Encoding {
    /// Account for `element` pushed at the front or back, as Redis'
    /// `quicklistPushHead` and `quicklistPushTail` do.
    fn push(&mut self, element: &[u8], front: bool) {
        match self {
            Encoding::Listpack(bytes) => *bytes += listpack_entry_size(element),
            Encoding::Quicklist(nodes) => {
                if is_large(element.len()) {
                    let node = Node {
                        bytes: element.len(),
                        count: 1,
                        plain: true,
                    };
                    if front {
                        nodes.push_front(node);
                    } else {
                        nodes.push_back(node);
                    }
                    return;
                }
                let end = if front {
                    nodes.front_mut()
                } else {
                    nodes.back_mut()
                };
                match end {
                    Some(node) if node.takes(element) => {
                        node.bytes += listpack_entry_size(element);
                        node.count += 1;
                    }
                    _ if front => nodes.push_front(Node::packed(element)),
                    _ => nodes.push_back(Node::packed(element)),
                }
            }
        }
    }

    /// Account for `element` popped from the front, then convert as
    /// Redis' `listTypeTryConversion` does for a list shrinking.
    fn pop_front(&mut self, element: &[u8]) {
        match self {
            Encoding::Listpack(bytes) => *bytes -= listpack_entry_size(element),
            Encoding::Quicklist(nodes) => {
                if let Some(node) = nodes.front_mut() {
                    node.count -= 1;
                    if node.count == 0 {
                        nodes.pop_front();
                    } else {
                        node.bytes -= listpack_entry_size(element);
                    }
                }
                self.try_listpack(LISTPACK_MAX / 2);
            }
        }
    }

    /// Become a listpack if the quicklist has one packed node of at most
    /// `limit` bytes, as Redis' `listTypeTryConvertQuicklist`.
    fn try_listpack(&mut self, limit: usize) {
        if let Encoding::Quicklist(nodes) = self {
            if let (1, Some(node)) = (nodes.len(), nodes.front()) {
                if !node.plain && node.bytes <= limit {
                    *self = Encoding::Listpack(node.bytes - LISTPACK_OVERHEAD);
                }
            }
        }
    }
}

/// A quicklist's nodes, as Redis' `DEBUG OBJECT` reports them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuicklistStats {
    pub nodes: usize,
    pub elements: usize,
    /// The bytes of every node's listpack, or of its element if plain:
    /// what the nodes take uncompressed.
    pub bytes: usize,
}

/// A list of elements, in chunks that clones share until one is written.
///
/// Elements are only added and removed at the ends, so every chunk but the
/// first and the last is full. That keeps indexing constant-time. Only the
/// first chunk may be empty, after a pop emptied it.
#[derive(Clone, Default)]
pub struct ListRecord {
    chunks: VecDeque<Arc<Chunk>>,
    len: usize,
    encoding: Encoding,
}

impl ListRecord {
    /// Redis' `OBJECT ENCODING` for this list.
    pub fn encoding(&self) -> &'static str {
        match self.encoding {
            Encoding::Listpack(_) => "listpack",
            Encoding::Quicklist(_) => "quicklist",
        }
    }

    /// The bytes Redis' `listTypeAllocSize` counts for this list: its
    /// listpack, or its quicklist with each node and the node's listpack
    /// or plain element.
    pub(super) fn alloc_size(&self) -> usize {
        match &self.encoding {
            Encoding::Listpack(bytes) => LISTPACK_OVERHEAD + bytes,
            Encoding::Quicklist(nodes) => {
                QUICKLIST_SIZE
                    + nodes
                        .iter()
                        .map(|node| QUICKLIST_NODE_SIZE + node.bytes)
                        .sum::<usize>()
            }
        }
    }

    /// Convert as Redis' `listTypeTryConversionAppend` does before a
    /// command pushes `elements`: a listpack becomes a quicklist of itself
    /// if their lengths would take it past [`LISTPACK_MAX`].
    pub fn before_push<'a>(&mut self, elements: impl IntoIterator<Item = &'a [u8]>) {
        let Encoding::Listpack(bytes) = self.encoding else {
            return;
        };
        let added: usize = elements.into_iter().map(<[u8]>::len).sum();
        if LISTPACK_OVERHEAD + bytes + added > LISTPACK_MAX {
            let mut nodes = VecDeque::new();
            if self.len > 0 {
                nodes.push_back(Node {
                    bytes: LISTPACK_OVERHEAD + bytes,
                    count: self.len,
                    plain: false,
                });
            }
            self.encoding = Encoding::Quicklist(nodes);
        }
    }

    /// Settle the encoding of a list just loaded, as Redis'
    /// `LIST_CONV_AUTO`: a listpack if it fits one, else a quicklist
    /// filled from the back.
    pub fn settle(&mut self) {
        let Encoding::Listpack(bytes) = self.encoding else {
            return;
        };
        if LISTPACK_OVERHEAD + bytes <= LISTPACK_MAX {
            return;
        }
        let mut encoding = Encoding::Quicklist(VecDeque::new());
        for element in self.iter() {
            encoding.push(element, false);
        }
        self.encoding = encoding;
    }

    /// Append a quicklist node read from an RDB file, keeping it as the
    /// file has it, as Redis' loader does: a plain node holds one element
    /// as is. An empty node is skipped, as in Redis. Call
    /// [`ListRecord::finish_load`] once every node is in.
    pub fn push_loaded_node(&mut self, elements: Vec<Element>, plain: bool) {
        if elements.is_empty() {
            return;
        }
        let node = Node {
            bytes: if plain {
                elements.iter().map(|e| e.len()).sum()
            } else {
                LISTPACK_OVERHEAD
                    + elements
                        .iter()
                        .map(|e| listpack_entry_size(e))
                        .sum::<usize>()
            },
            count: elements.len(),
            plain,
        };
        let mut nodes = match std::mem::take(&mut self.encoding) {
            Encoding::Quicklist(nodes) => nodes,
            Encoding::Listpack(_) => VecDeque::new(),
        };
        // Pushed with the encoding set aside, so it counts the node alone.
        self.extend(elements);
        nodes.push_back(node);
        self.encoding = Encoding::Quicklist(nodes);
    }

    /// Settle the encoding of a quicklist just loaded node by node, as
    /// Redis' `LIST_CONV_AUTO`: a listpack only if it is one packed node
    /// that fits one.
    pub fn finish_load(&mut self) {
        self.encoding.try_listpack(LISTPACK_MAX);
    }

    /// The nodes Redis would hold this list in, in order, as each one's
    /// number of elements and whether it is plain: a listpack is one packed
    /// node. An RDB snapshot saves the list node by node, as Redis does.
    pub fn node_layout(&self) -> Vec<(usize, bool)> {
        match &self.encoding {
            Encoding::Listpack(_) => vec![(self.len, false)],
            Encoding::Quicklist(nodes) => {
                nodes.iter().map(|node| (node.count, node.plain)).collect()
            }
        }
    }

    /// The nodes of a quicklist, as `DEBUG OBJECT` reports them, or `None`
    /// for a listpack.
    pub fn quicklist_stats(&self) -> Option<QuicklistStats> {
        let Encoding::Quicklist(nodes) = &self.encoding else {
            return None;
        };
        Some(QuicklistStats {
            nodes: nodes.len(),
            elements: self.len,
            bytes: nodes.iter().map(|node| node.bytes).sum(),
        })
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn push_back(&mut self, element: Element) {
        self.encoding.push(&element, false);
        match self.chunks.back_mut() {
            Some(chunk) if chunk.len() < CHUNK => Arc::make_mut(chunk).push_back(element),
            _ => {
                let chunk = self.new_chunk(element);
                self.chunks.push_back(chunk);
            }
        }
        self.len += 1;
    }

    pub fn push_front(&mut self, element: Element) {
        self.encoding.push(&element, true);
        match self.chunks.front_mut() {
            Some(chunk) if chunk.len() < CHUNK => Arc::make_mut(chunk).push_front(element),
            _ => {
                let chunk = self.new_chunk(element);
                self.chunks.push_front(chunk);
            }
        }
        self.len += 1;
    }

    /// A chunk holding `element`. A list that already filled a chunk is
    /// likely to fill this one too, so it gets room for a full chunk at
    /// once; a new list starts small.
    fn new_chunk(&self, element: Element) -> Arc<Chunk> {
        let mut chunk = if self.chunks.is_empty() {
            Chunk::new()
        } else {
            Chunk::with_capacity(CHUNK)
        };
        chunk.push_back(element);
        Arc::new(chunk)
    }

    pub fn pop_front(&mut self) -> Option<Element> {
        if self.chunks.front()?.is_empty() {
            self.chunks.pop_front();
        }
        let chunk = self.chunks.front_mut()?;
        let element = if let Some(chunk) = Arc::get_mut(chunk) {
            // An emptied chunk stays until the next pop, so `LPUSH` and
            // `LPOP` alternating at a chunk boundary reuse it.
            chunk.pop_front()
        } else if chunk.len() == 1 {
            // A shared chunk of one is dropped, not copied just to empty it.
            self.chunks.pop_front()?.front().cloned()
        } else {
            Arc::make_mut(chunk).pop_front()
        };
        self.len -= 1;
        if let Some(element) = &element {
            self.encoding.pop_front(element);
        }
        element
    }

    /// Copies of the elements from `start` to `end`, inclusive. Both must
    /// be less than [`len`](Self::len).
    pub fn range(&self, start: usize, end: usize) -> Vec<Element> {
        debug_assert!(start <= end && end < self.len);
        let (first, from) = self.locate(start);
        let (last, to) = self.locate(end);
        let mut elements = Vec::with_capacity(end + 1 - start);
        for (i, chunk) in self.chunks.range(first..=last).enumerate() {
            let from = if i == 0 { from } else { 0 };
            let to = if first + i == last {
                to + 1
            } else {
                chunk.len()
            };
            elements.extend(chunk.range(from..to).cloned());
        }
        elements
    }

    pub fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.chunks
            .iter()
            .flat_map(|chunk| chunk.iter().map(|e| &**e))
    }

    /// The chunk holding element `index`, and its offset there.
    fn locate(&self, index: usize) -> (usize, usize) {
        let first = self.chunks.front().map_or(0, |chunk| chunk.len());
        if index < first {
            (0, index)
        } else {
            let rest = index - first;
            (1 + rest / CHUNK, rest % CHUNK)
        }
    }

    /// How many of this list's chunks `other` does not share.
    #[cfg(test)]
    pub(super) fn chunks_not_shared_with(&self, other: &Self) -> usize {
        self.chunks
            .iter()
            .filter(|chunk| !other.chunks.iter().any(|theirs| Arc::ptr_eq(chunk, theirs)))
            .count()
    }
}

impl Extend<Element> for ListRecord {
    fn extend<I: IntoIterator<Item = Element>>(&mut self, elements: I) {
        for element in elements {
            self.push_back(element);
        }
    }
}

impl FromIterator<Element> for ListRecord {
    /// A list of `elements`, encoded as Redis encodes one it loads.
    fn from_iter<I: IntoIterator<Item = Element>>(elements: I) -> Self {
        let mut list = Self::default();
        list.extend(elements);
        list.settle();
        list
    }
}

/// A list of UTF-8 `elements`, for tests.
#[cfg(test)]
impl FromIterator<String> for ListRecord {
    fn from_iter<I: IntoIterator<Item = String>>(elements: I) -> Self {
        elements
            .into_iter()
            .map(|element| Element::from(element.into_bytes()))
            .collect()
    }
}

#[cfg(test)]
impl<const N: usize> From<[String; N]> for ListRecord {
    fn from(elements: [String; N]) -> Self {
        elements.into_iter().collect()
    }
}

impl std::fmt::Debug for ListRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(
                self.iter()
                    .map(|element| element.escape_ascii().to_string()),
            )
            .finish()
    }
}

/// `elements` as strings, for tests that push only UTF-8.
#[cfg(test)]
pub(crate) fn strings(elements: Vec<Element>) -> Vec<String> {
    elements
        .into_iter()
        .map(|element| String::from_utf8(element.to_vec()).unwrap())
        .collect()
}

impl Store {
    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn rpush(&self, key: &[u8], elements: &[impl AsRef<[u8]>]) -> Result<i64> {
        let len = self.with_value_mut(
            key,
            Some((Classes::LIST, "rpush")),
            |list: &mut ListRecord| {
                list.before_push(elements.iter().map(AsRef::as_ref));
                for element in elements {
                    list.push_back(Element::from(element.as_ref()));
                }
                Ok((list.len(), true))
            },
        )?;
        self.dirtied(elements.len());
        self.mark_list_ready(key);
        Ok(i64::try_from(len).unwrap_or(i64::MAX))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn lpop(&self, key: &[u8], count: usize) -> Result<Vec<Element>> {
        self.with_value_get_mut(
            key,
            Some((Classes::LIST, "lpop")),
            |list: &mut ListRecord| {
                // The count is the client's, so it must not size the buffer.
                let count = count.min(list.len());
                let mut result = Vec::with_capacity(count);
                for _ in 0..count {
                    if let Some(val) = list.pop_front() {
                        result.push(val);
                    } else {
                        break;
                    }
                }
                let changed = !result.is_empty();
                Ok((result, changed))
            },
        )
        .inspect(|popped| self.dirtied(popped.len()))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn lpush(&self, key: &[u8], elements: &[impl AsRef<[u8]>]) -> Result<i64> {
        let len = self.with_value_mut(
            key,
            Some((Classes::LIST, "lpush")),
            |list: &mut ListRecord| {
                list.before_push(elements.iter().map(AsRef::as_ref));
                for element in elements {
                    list.push_front(Element::from(element.as_ref()));
                }
                Ok((list.len(), true))
            },
        )?;
        self.dirtied(elements.len());
        self.mark_list_ready(key);
        Ok(i64::try_from(len).unwrap_or(i64::MAX))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn lrange(&self, key: &[u8], start: i64, end: i64) -> Result<Vec<Element>> {
        let Some(entry) = self.read(key) else {
            return Ok(Vec::new());
        };
        let Value::List(list) = &entry.value else {
            bail!(RedisError::WrongType);
        };

        let len = i64::try_from(list.len()).unwrap_or(i64::MAX);
        let start = if start < 0 { len + start } else { start }.max(0);
        let end = if end < 0 { len + end } else { end }.min(len - 1);
        if start > end {
            return Ok(Vec::new());
        }
        // Both are now within `0..len`, so the conversions cannot fail.
        let (start, end) = (
            usize::try_from(start).unwrap_or_default(),
            usize::try_from(end).unwrap_or_default(),
        );
        Ok(list.range(start, end))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-list value.
    pub fn llen(&self, key: &[u8]) -> Result<i64> {
        let Some(entry) = self.read(key) else {
            return Ok(0);
        };
        let Value::List(list) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(i64::try_from(list.len()).unwrap_or(i64::MAX))
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::Instant;

    use super::*;

    /// `text` as an element.
    fn e(text: &str) -> Element {
        Element::from(text.as_bytes())
    }

    /// Every chunk but the ends is full, only the first may be empty, and
    /// `len` adds up.
    fn check(list: &ListRecord) {
        let final_chunk = list.chunks.len().saturating_sub(1);
        for (i, chunk) in list.chunks.iter().enumerate() {
            assert!(i == 0 || !chunk.is_empty());
            assert!(chunk.len() <= CHUNK);
            if i != 0 && i != final_chunk {
                assert_eq!(chunk.len(), CHUNK);
            }
        }
        assert_eq!(list.chunks.iter().map(|c| c.len()).sum::<usize>(), list.len);
    }

    #[test]
    fn behaves_like_a_deque() {
        let mut list = ListRecord::default();
        let mut model = VecDeque::new();
        // A fixed pseudo-random mix of pushes at both ends and pops, long
        // enough to cross many chunk boundaries each way.
        let mut seed: u32 = 1;
        for i in 0..20_000 {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            let element = e(&i.to_string());
            match (seed >> 16) % 5 {
                0 | 1 => {
                    list.push_back(element.clone());
                    model.push_back(element);
                }
                2 => {
                    list.push_front(element.clone());
                    model.push_front(element);
                }
                _ => assert_eq!(list.pop_front(), model.pop_front()),
            }
            check(&list);
            assert_eq!(list.len(), model.len());
        }
        assert!(list.iter().eq(model.iter().map(|element| &element[..])));
        for start in (0..model.len()).step_by(37) {
            for end in (start..model.len()).step_by(101) {
                assert!(list.range(start, end).iter().eq(model.range(start..=end)));
            }
        }
    }

    #[test]
    fn a_write_copies_one_chunk_of_a_shared_list() {
        let mut list: ListRecord = (0..10 * CHUNK).map(|i| i.to_string()).collect();
        let shared = list.clone();
        list.push_back(e("back"));
        list.push_front(e("front"));
        list.pop_front();
        list.pop_front();
        // The front chunk lost an element and was copied. The back chunk
        // was full, so the push added a new one and left the old one shared.
        assert_eq!(list.chunks_not_shared_with(&shared), 2);
        assert_eq!(shared.chunks_not_shared_with(&list), 1);
        assert_eq!(shared.len(), 10 * CHUNK);
        assert!(shared.iter().eq((0..10 * CHUNK)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .iter()
            .map(String::as_bytes)));
        assert_eq!(list.len(), 10 * CHUNK);
        assert_eq!(list.iter().next(), Some(&b"1"[..]));
        assert_eq!(list.iter().last(), Some(&b"back"[..]));
    }

    #[test]
    fn pushing_and_popping_at_a_chunk_boundary_reuses_the_chunk() {
        let mut list: ListRecord = (0..CHUNK).map(|i| i.to_string()).collect();
        list.push_front(e("a"));
        let front = Arc::as_ptr(&list.chunks[0]);
        for _ in 0..3 {
            assert_eq!(list.pop_front().as_deref(), Some(&b"a"[..]));
            check(&list);
            list.push_front(e("a"));
            assert_eq!(Arc::as_ptr(&list.chunks[0]), front);
        }
        assert_eq!(list.pop_front().as_deref(), Some(&b"a"[..]));
        assert_eq!(list.pop_front().as_deref(), Some(&b"0"[..]));
        assert_eq!(list.chunks.len(), 1);
        check(&list);
    }

    #[test]
    fn popping_a_shared_chunk_of_one_drops_it_without_copying() {
        let mut list: ListRecord = (0..CHUNK).map(|i| i.to_string()).collect();
        list.push_front(e("front"));
        assert_eq!(list.chunks.len(), 2);
        let shared = list.clone();
        assert_eq!(list.pop_front().as_deref(), Some(&b"front"[..]));
        assert_eq!(list.chunks.len(), 1);
        assert!(Arc::ptr_eq(&list.chunks[0], &shared.chunks[1]));
        assert_eq!(shared.len(), CHUNK + 1);
    }

    /// `RPUSH key` with `n` copies of `element`, as the store runs it.
    fn rpush(list: &mut ListRecord, n: usize, element: &str) {
        list.before_push(std::iter::repeat_n(element.as_bytes(), n));
        for _ in 0..n {
            list.push_back(e(element));
        }
    }

    /// Each case is what Redis 8.12 reports for the same pushes and pops.
    #[test]
    fn the_encoding_converts_as_in_redis() {
        for (n, size, pops, pushed, popped) in [
            (1, 8100, 0, "listpack", "listpack"),
            (1, 8200, 0, "quicklist", "quicklist"),
            (100, 80, 1, "listpack", "listpack"),
            (2, 5000, 1, "quicklist", "quicklist"),
            (3, 3000, 1, "quicklist", "quicklist"),
            (3, 3000, 2, "quicklist", "listpack"),
            (20, 1000, 12, "quicklist", "quicklist"),
            (20, 1000, 18, "quicklist", "listpack"),
        ] {
            let mut list = ListRecord::default();
            rpush(&mut list, n, &"w".repeat(size));
            assert_eq!(list.encoding(), pushed, "{n}x{size}");
            for _ in 0..pops {
                list.pop_front();
            }
            assert_eq!(list.encoding(), popped, "{n}x{size} after {pops} pops");
        }
        // Pushed one at a time, a list converts once its listpack is full.
        let mut list = ListRecord::default();
        for _ in 0..90 {
            rpush(&mut list, 1, &"z".repeat(90));
        }
        assert_eq!(list.encoding(), "quicklist");
    }

    /// As Redis loads a quicklist: node by node, a listpack only if it is
    /// one packed node that fits one.
    #[test]
    fn a_loaded_quicklist_keeps_its_nodes() {
        let small = |n: usize| vec![e("v"); n];
        let mut one = ListRecord::default();
        one.push_loaded_node(small(3), false);
        one.push_loaded_node(Vec::new(), false);
        one.finish_load();
        assert_eq!(one.encoding(), "listpack");
        assert_eq!(one.len(), 3);

        let mut plain = ListRecord::default();
        plain.push_loaded_node(small(1), true);
        plain.finish_load();
        assert_eq!(plain.encoding(), "quicklist");

        let mut two = ListRecord::default();
        two.push_loaded_node(small(2), false);
        two.push_loaded_node(small(2), false);
        two.finish_load();
        assert_eq!(two.encoding(), "quicklist");
        assert_eq!(two.iter().count(), 4);
        // Once the first node is popped away, one small node is left.
        two.pop_front();
        assert_eq!(two.encoding(), "quicklist");
        two.pop_front();
        assert_eq!(two.encoding(), "listpack");
        assert_eq!(two.len(), 2);
    }

    #[test]
    fn integers_are_read_as_string2ll_reads_them() {
        for text in ["0", "-1", "9223372036854775807", "-9223372036854775808"] {
            assert_eq!(as_integer(text.as_bytes()), text.parse().ok(), "{text}");
        }
        for text in ["", "-0", "01", "+1", " 1", "1 ", "-", "9223372036854775808"] {
            assert_eq!(as_integer(text.as_bytes()), None, "{text:?}");
        }
        assert_eq!(listpack_entry_size(b"127"), 2);
        assert_eq!(listpack_entry_size(b"128"), 3);
        assert_eq!(listpack_entry_size("a".repeat(63).as_bytes()), 65);
        assert_eq!(listpack_entry_size("a".repeat(64).as_bytes()), 67);
    }

    #[test]
    fn lrange_clamps_and_handles_empty_ranges() {
        let store = Store::default();
        store.rpush(b"l", &["a", "b", "c"]).unwrap();
        let range = |start, end| strings(store.lrange(b"l", start, end).unwrap());
        let none: [&str; 0] = [];
        assert_eq!(range(0, -1), ["a", "b", "c"]);
        assert_eq!(range(-2, -1), ["b", "c"]);
        assert_eq!(range(-100, 100), ["a", "b", "c"]);
        assert_eq!(range(1, 1), ["b"]);
        assert_eq!(range(2, 1), none);
        assert_eq!(range(3, 10), none);
        assert_eq!(range(-1, -2), none);
        assert_eq!(range(0, -4), none);
        assert_eq!(strings(store.lrange(b"missing", 0, -1).unwrap()), none);

        store.lpop(b"l", 3).unwrap();
        assert_eq!(range(0, -1), none);
        assert_eq!(range(0, 0), none);
    }

    /// Prints what list commands cost with no snapshot holding the list.
    /// Run it with
    /// `cargo test --release --lib -- --ignored --nocapture list_cost`.
    #[test]
    #[ignore = "a measurement, not a check"]
    fn list_cost() {
        const N: u32 = 2_000_000;
        fn time(what: &str, ops: u32, f: impl FnOnce()) {
            let start = Instant::now();
            f();
            eprintln!("{what}: {:?} per call", start.elapsed() / ops);
        }
        let store = Store::default();
        time("RPUSH of one element", N, || {
            for _ in 0..N {
                store.rpush(b"l", &["element"]).unwrap();
            }
        });
        time("LPUSH of one element", N, || {
            for _ in 0..N {
                store.lpush(b"l", &["element"]).unwrap();
            }
        });
        time("LRANGE of 100 elements", N / 10, || {
            for _ in 0..N / 10 {
                store.lrange(b"l", 0, 99).unwrap();
            }
        });
        time("LRANGE of 100 elements from the middle", N / 10, || {
            for _ in 0..N / 10 {
                store.lrange(b"l", 2_000_000, 2_000_099).unwrap();
            }
        });
        time("LPOP until empty", 2 * N, || {
            for _ in 0..2 * N {
                store.lpop(b"l", 1).unwrap();
            }
        });
        // A list whose length is a multiple of any chunk size up to 1024,
        // so each LPUSH may start a chunk and each LPOP drop it.
        let items: Vec<String> = (0..1024).map(|i| i.to_string()).collect();
        let refs: Vec<&str> = items.iter().map(String::as_str).collect();
        store.rpush(b"l", &refs).unwrap();
        time("LPUSH then LPOP at a chunk boundary", N, || {
            for _ in 0..N {
                store.lpush(b"l", &["element"]).unwrap();
                store.lpop(b"l", 1).unwrap();
            }
        });
    }
}
