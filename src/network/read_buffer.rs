//! One read buffer shared by a thread's connections, like Redis'
//! `thread_reusable_qb`.
//!
//! With a buffer each, every read lands in memory that has left the CPU's
//! cache. The buffer another connection just emptied is still in cache. Idle
//! connections also hold no buffer.

use std::{cell::Cell, future::poll_fn, future::Future, io, pin::pin};

use bytes::BytesMut;
use tokio::io::{AsyncRead, AsyncReadExt};

/// Redis' `PROTO_IOBUF_LEN`.
pub const READ_BUFFER_SIZE: usize = 16 * 1024;
/// Larger buffers, grown for a long request or a leader's dataset, stay with
/// their connection.
const SPARE_MAX: usize = 4 * READ_BUFFER_SIZE;

thread_local! {
    static SPARE: Cell<BytesMut> = Cell::new(BytesMut::new());
}

/// Append what `stream` has to `buffer`; 0 bytes means the stream ended.
/// Cancel-safe.
///
/// # Errors
/// Fails if the read does.
pub async fn fill(
    stream: &mut (impl AsyncRead + Unpin),
    buffer: &mut BytesMut,
) -> io::Result<usize> {
    poll_fn(|context| {
        // Requests split from its own buffer may still hold it.
        if buffer.is_empty() && !buffer.try_reclaim(READ_BUFFER_SIZE) {
            *buffer = SPARE.take();
        }
        // Reclaims consumed space at the front before growing, once the
        // previous batch's requests (which share that memory) are dropped.
        buffer.reserve(READ_BUFFER_SIZE);
        let read = pin!(stream.read_buf(buffer)).poll(context);
        if buffer.is_empty() && buffer.capacity() <= SPARE_MAX {
            SPARE.set(std::mem::take(buffer));
        }
        read
    })
    .await
}
