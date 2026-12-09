//! Outgoing reply buffer.
//!
//! Small replies are encoded into one contiguous buffer. Large stored values
//! are held by reference instead and sent with a vectored write, so a GET
//! never copies the value in user space.

use std::io::IoSlice;
use std::sync::Arc;

use resp::Value;
use smallvec::SmallVec;

use super::resp::{encode_bulk_bytes, encode_header, encode_into};

/// Values at least this long are sent by reference rather than copied.
/// Below it, a copy is cheaper than an extra `iovec` entry.
///
/// Redis and Valkey share only from 16 KiB (64 KiB with I/O threads), but
/// their reference path costs more than one reference-count update, and
/// with I/O threads a copy makes the command thread read the whole value.
const SHARE_MIN_LEN: usize = 512;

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

    pub fn extend_from_slice(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub fn push_value(&mut self, value: &Value) {
        encode_into(value, &mut self.buf);
    }

    pub fn push_array_header(&mut self, len: usize) {
        encode_header(b'*', len, &mut self.buf);
    }

    /// Append `value` as a bulk string, by reference if it is large.
    pub fn push_bulk_shared(&mut self, value: Arc<[u8]>) {
        if value.len() < SHARE_MIN_LEN {
            encode_bulk_bytes(&value, &mut self.buf);
            return;
        }
        encode_header(b'$', value.len(), &mut self.buf);
        self.shared.push((self.buf.len(), value));
        self.buf.extend_from_slice(b"\r\n");
    }

    #[must_use]
    pub fn as_contiguous(&self) -> Option<&[u8]> {
        self.shared.is_empty().then_some(self.buf.as_slice())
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
}
