//! Outgoing reply buffer.
//!
//! Small replies are encoded into one contiguous buffer. Large stored values
//! are held by reference instead and sent with a vectored write, so a GET
//! never copies the value in user space.

use std::io::IoSlice;
use std::sync::Arc;

use bytes::Bytes;
use smallvec::SmallVec;

use super::resp::{self, Proto, Value};

/// Values at least this long are sent by reference rather than copied.
/// Below it, a copy is cheaper than an extra `iovec` entry.
///
/// Redis and Valkey share only from 16 KiB (64 KiB with I/O threads), but
/// their reference path costs more than one reference-count update, and
/// with I/O threads a copy makes the command thread read the whole value.
const SHARE_MIN_LEN: usize = 512;

/// The size of Redis' reply blocks, which it frees as each is written.
pub const PROTO_REPLY_CHUNK_BYTES: usize = 16 * 1024;

/// RESP-encoded replies for one batch of requests.
#[derive(Default)]
pub struct Reply {
    /// Encoded bytes, excluding shared values.
    buf: Vec<u8>,
    /// Shared values, each sent just before `buf[offset..]`.
    shared: Vec<(usize, Arc<[u8]>)>,
}

impl Reply {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty() && self.shared.is_empty()
    }

    /// Bytes this sends, shared values included.
    #[must_use]
    pub fn len(&self) -> usize {
        self.buf.len()
            + self
                .shared
                .iter()
                .map(|(_, value)| value.len())
                .sum::<usize>()
    }

    pub fn clear(&mut self) {
        self.buf.clear();
        self.shared.clear();
    }

    /// Enough room if they are short or shared.
    pub fn reserve(&mut self, replies: usize) {
        const HEADER: usize = 32;
        self.buf.reserve(replies * HEADER);
        self.shared.reserve(replies);
    }

    pub fn extend_from_slice(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub fn push_value(&mut self, value: &Value, proto: Proto) {
        resp::encode_into(value, proto, &mut self.buf);
    }

    pub fn push_array_header(&mut self, len: usize) {
        resp::encode_header(b'*', len, &mut self.buf);
    }

    /// Append `value` as a bulk string, by reference if it is large.
    pub fn push_bulk_shared(&mut self, value: Arc<[u8]>) {
        if value.len() < SHARE_MIN_LEN {
            resp::encode_bulk_bytes(&value, &mut self.buf);
            return;
        }
        resp::encode_header(b'$', value.len(), &mut self.buf);
        self.shared.push((self.buf.len(), value));
        self.buf.extend_from_slice(b"\r\n");
    }

    #[must_use]
    pub fn as_contiguous(&self) -> Option<&[u8]> {
        self.shared.is_empty().then_some(self.buf.as_slice())
    }

    /// The lengths of the parts of [`Reply::io_slices`] an output buffer
    /// counts in full until all of each is written, in order: as Redis
    /// holds encoded replies in blocks of `PROTO_REPLY_CHUNK_BYTES`, and a
    /// large value by reference, which it counts until the whole value is
    /// written.
    #[must_use]
    pub fn counted_parts(&self) -> Vec<usize> {
        let mut parts = Vec::new();
        let mut start = 0;
        for (offset, value) in &self.shared {
            push_chunked(&mut parts, offset - start);
            parts.push(value.len());
            start = *offset;
        }
        push_chunked(&mut parts, self.buf.len() - start);
        parts
    }

    /// The bytes of [`Reply::io_slices`] after the first `skip`, to be
    /// kept: encoded bytes copied, shared values by reference.
    #[must_use]
    pub fn chunks_after(&self, mut skip: usize) -> Vec<Bytes> {
        let mut chunks = Vec::new();
        let mut keep = |bytes: &[u8], shared: Option<&Arc<[u8]>>| {
            if skip >= bytes.len() {
                skip -= bytes.len();
                return;
            }
            chunks.push(match shared {
                Some(value) => Bytes::from_owner(Arc::clone(value)).slice(skip..),
                None => Bytes::copy_from_slice(&bytes[skip..]),
            });
            skip = 0;
        };
        let mut start = 0;
        for (offset, value) in &self.shared {
            keep(&self.buf[start..*offset], None);
            keep(value, Some(value));
            start = *offset;
        }
        keep(&self.buf[start..], None);
        chunks
    }

    #[must_use]
    pub fn io_slices(&self) -> SmallVec<[IoSlice<'_>; 32]> {
        let mut slices = SmallVec::with_capacity(2 * self.shared.len() + 1);
        let mut start = 0;
        for (offset, value) in &self.shared {
            if *offset > start {
                slices.push(IoSlice::new(&self.buf[start..*offset]));
            }
            slices.push(IoSlice::new(value));
            start = *offset;
        }
        if start < self.buf.len() {
            slices.push(IoSlice::new(&self.buf[start..]));
        }
        slices
    }
}

/// Push `len` encoded bytes to `parts` as Redis' reply blocks hold them.
fn push_chunked(parts: &mut Vec<usize>, len: usize) {
    let mut left = len;
    while left > 0 {
        let part = left.min(PROTO_REPLY_CHUNK_BYTES);
        parts.push(part);
        left -= part;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(reply: &Reply) -> Vec<u8> {
        reply.io_slices().iter().flat_map(|s| s.to_vec()).collect()
    }

    #[test]
    fn small_values_are_copied_large_values_shared() {
        let mut reply = Reply::default();
        reply.push_bulk_shared(Arc::from(&b"hi"[..]));
        assert!(reply.as_contiguous().is_some());

        let big: Arc<[u8]> = Arc::from(vec![b'x'; SHARE_MIN_LEN]);
        reply.push_bulk_shared(Arc::clone(&big));
        reply.extend_from_slice(b"+OK\r\n");
        assert!(reply.as_contiguous().is_none());

        let mut expected = b"$2\r\nhi\r\n$512\r\n".to_vec();
        expected.extend_from_slice(&big);
        expected.extend_from_slice(b"\r\n+OK\r\n");
        assert_eq!(wire(&reply), expected);
        assert_eq!(reply.len(), expected.len());

        reply.clear();
        assert!(reply.is_empty());
        assert_eq!(Arc::strong_count(&big), 1);
    }

    #[test]
    fn chunks_after_keep_the_rest_and_share_large_values() {
        let mut reply = Reply::default();
        reply.extend_from_slice(b"+OK\r\n");
        let big: Arc<[u8]> = Arc::from(vec![b'x'; SHARE_MIN_LEN]);
        reply.push_bulk_shared(Arc::clone(&big));
        let whole = wire(&reply);
        for skip in [0, 3, 5, 12, whole.len() - 2, whole.len()] {
            let kept: Vec<u8> = reply.chunks_after(skip).concat();
            assert_eq!(kept, whole[skip..], "skip {skip}");
        }
        let chunks = reply.chunks_after(12);
        reply.clear();
        // The value is held by reference, not copied.
        assert_eq!(Arc::strong_count(&big), 2);
        drop(chunks);
        assert_eq!(Arc::strong_count(&big), 1);
    }

    #[test]
    fn counted_parts_hold_encoded_bytes_in_blocks_and_values_whole() {
        let mut reply = Reply::default();
        reply.extend_from_slice(&vec![b'+'; PROTO_REPLY_CHUNK_BYTES + 1]);
        let big: Arc<[u8]> = Arc::from(vec![b'x'; 3 * PROTO_REPLY_CHUNK_BYTES]);
        reply.push_bulk_shared(big);
        let header = format!("${}\r\n", 3 * PROTO_REPLY_CHUNK_BYTES).len();
        assert_eq!(
            reply.counted_parts(),
            [
                PROTO_REPLY_CHUNK_BYTES,
                1 + header,
                3 * PROTO_REPLY_CHUNK_BYTES,
                2
            ]
        );
        assert_eq!(reply.counted_parts().iter().sum::<usize>(), reply.len());
    }
}
