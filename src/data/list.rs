//! A list stored in shared chunks, so that copying it on write (see
//! `ValueVariant::from_value_mut`) costs a pointer per chunk plus the one
//! chunk written, not the whole list, much as Redis's quicklist and fork's
//! per-page copy-on-write do.

use std::{collections::VecDeque, sync::Arc};

/// The most elements a chunk holds. A first write after a snapshot copies
/// a pointer per chunk and the elements of one chunk, so this balances the
/// two.
const CHUNK: usize = 128;

type Chunk = VecDeque<String>;

/// A list of strings, in chunks that clones share until one is written.
///
/// Elements are only added and removed at the ends, so every chunk but the
/// first and the last is full. That keeps indexing constant-time. Only the
/// first chunk may be empty, after a pop emptied it.
#[derive(Clone, Default)]
pub struct ListRecord {
    chunks: VecDeque<Arc<Chunk>>,
    len: usize,
}

impl ListRecord {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn push_back(&mut self, element: String) {
        match self.chunks.back_mut() {
            Some(chunk) if chunk.len() < CHUNK => Arc::make_mut(chunk).push_back(element),
            _ => {
                let chunk = self.new_chunk(element);
                self.chunks.push_back(chunk);
            }
        }
        self.len += 1;
    }

    pub fn push_front(&mut self, element: String) {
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
    fn new_chunk(&self, element: String) -> Arc<Chunk> {
        let mut chunk = if self.chunks.is_empty() {
            Chunk::new()
        } else {
            Chunk::with_capacity(CHUNK)
        };
        chunk.push_back(element);
        Arc::new(chunk)
    }

    pub fn pop_front(&mut self) -> Option<String> {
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
        element
    }

    /// Copies of the elements from `start` to `end`, inclusive. Both must
    /// be less than [`len`](Self::len).
    pub fn range(&self, start: usize, end: usize) -> Vec<String> {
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

    pub fn iter(&self) -> impl Iterator<Item = &String> {
        self.chunks.iter().flat_map(|chunk| chunk.iter())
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

impl Extend<String> for ListRecord {
    fn extend<I: IntoIterator<Item = String>>(&mut self, elements: I) {
        for element in elements {
            self.push_back(element);
        }
    }
}

impl FromIterator<String> for ListRecord {
    fn from_iter<I: IntoIterator<Item = String>>(elements: I) -> Self {
        let mut list = Self::default();
        list.extend(elements);
        list
    }
}

impl<const N: usize> From<[String; N]> for ListRecord {
    fn from(elements: [String; N]) -> Self {
        elements.into_iter().collect()
    }
}

impl std::fmt::Debug for ListRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            let element = i.to_string();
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
        assert!(list.iter().eq(model.iter()));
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
        list.push_back("back".into());
        list.push_front("front".into());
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
            .iter()));
        assert_eq!(list.len(), 10 * CHUNK);
        assert_eq!(list.iter().next().map(String::as_str), Some("1"));
        assert_eq!(list.iter().last().map(String::as_str), Some("back"));
    }

    #[test]
    fn pushing_and_popping_at_a_chunk_boundary_reuses_the_chunk() {
        let mut list: ListRecord = (0..CHUNK).map(|i| i.to_string()).collect();
        list.push_front("a".into());
        let front = Arc::as_ptr(&list.chunks[0]);
        for _ in 0..3 {
            assert_eq!(list.pop_front().as_deref(), Some("a"));
            check(&list);
            list.push_front("a".into());
            assert_eq!(Arc::as_ptr(&list.chunks[0]), front);
        }
        assert_eq!(list.pop_front().as_deref(), Some("a"));
        assert_eq!(list.pop_front().as_deref(), Some("0"));
        assert_eq!(list.chunks.len(), 1);
        check(&list);
    }

    #[test]
    fn popping_a_shared_chunk_of_one_drops_it_without_copying() {
        let mut list: ListRecord = (0..CHUNK).map(|i| i.to_string()).collect();
        list.push_front("front".into());
        assert_eq!(list.chunks.len(), 2);
        let shared = list.clone();
        assert_eq!(list.pop_front().as_deref(), Some("front"));
        assert_eq!(list.chunks.len(), 1);
        assert!(Arc::ptr_eq(&list.chunks[0], &shared.chunks[1]));
        assert_eq!(shared.len(), CHUNK + 1);
    }
}
