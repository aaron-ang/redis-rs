//! A client or replica TCP connection: buffered request reads and reply writes.

use std::io::IoSlice;

use anyhow::{bail, ensure, Context, Result};
use bytes::{Buf, Bytes, BytesMut};
use resp::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use super::reply::Reply;
use super::request::{Request, RequestParser};
use super::resp::{encode_into, find_crlf};

/// Initial and minimum free space for a read buffer. Matches Redis'
/// `PROTO_IOBUF_LEN`.
const READ_BUFFER_SIZE: usize = 16 * 1024;

pub struct Connection {
    pub(super) stream: TcpStream,
    buffer: BytesMut,
    parser: RequestParser,
    /// Bytes of empty arrays consumed by a `read_requests` call that has not
    /// returned yet. Kept here so cancelling the call loses no count.
    skipped: usize,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        Connection {
            stream,
            buffer: BytesMut::with_capacity(READ_BUFFER_SIZE),
            parser: RequestParser::default(),
            skipped: 0,
        }
    }

    /// Cancel-safe.
    async fn fill_buffer(&mut self) -> Result<()> {
        // Reclaims consumed space at the front before growing, once the
        // previous batch's requests (which share that memory) are dropped.
        self.buffer.reserve(READ_BUFFER_SIZE);
        if self.stream.read_buf(&mut self.buffer).await? == 0 {
            bail!("Connection closed")
        }
        Ok(())
    }

    /// Replace `out` with every complete request currently buffered, reading
    /// from the socket until at least one is available, and return the bytes
    /// consumed, including skipped empty arrays. Each request's `offset` is
    /// relative to the start of those bytes. Cancel-safe: the buffer only
    /// changes after a read completes.
    ///
    /// # Errors
    /// Returns an error if the connection closes or fails, or for malformed
    /// RESP (after the requests before it have been returned).
    pub async fn read_requests(&mut self, out: &mut Vec<Request>) -> Result<usize> {
        // Drop the previous batch first so its buffer memory can be reused.
        out.clear();
        loop {
            let consumed = self.parser.split(&mut self.buffer, out)?;
            if !out.is_empty() {
                let skipped = std::mem::take(&mut self.skipped);
                if skipped > 0 {
                    // Earlier reads held only empty arrays.
                    for request in out.iter_mut() {
                        request.shift_offset(skipped);
                    }
                }
                return Ok(skipped + consumed);
            }
            self.skipped += consumed;
            self.fill_buffer().await?;
        }
    }

    /// Read one CRLF-terminated line, such as a handshake reply, without the
    /// CRLF. Bytes after it stay buffered for the next read. Leading `\n`s
    /// are skipped: a Redis leader sends them to keep the link alive while
    /// it prepares a snapshot.
    ///
    /// # Errors
    /// Returns an error if the connection closes, or the line is not UTF-8.
    pub async fn read_line(&mut self) -> Result<String> {
        loop {
            let newlines = self.buffer.iter().take_while(|&&b| b == b'\n').count();
            self.buffer.advance(newlines);
            if let Some(end) = find_crlf(&self.buffer) {
                let line = self.buffer.split_to(end + 2);
                return Ok(std::str::from_utf8(&line[..end])?.to_owned());
            }
            self.fill_buffer().await?;
        }
    }

    /// Read an RDB transfer from a leader: `$<len>\r\n` and `len` bytes,
    /// with no trailing CRLF. Bytes after it stay buffered.
    ///
    /// # Errors
    /// Returns an error if the connection closes or the header is invalid.
    pub async fn read_rdb(&mut self) -> Result<Bytes> {
        let header = self.read_line().await?;
        let len = header
            .strip_prefix('$')
            .context("Expected an RDB transfer")?;
        ensure!(
            !len.starts_with("EOF:"),
            "Diskless RDB transfers are not supported"
        );
        let len: usize = len.parse().context("Invalid RDB transfer length")?;
        while self.buffer.len() < len {
            self.buffer.reserve(len - self.buffer.len());
            self.fill_buffer().await?;
        }
        Ok(self.buffer.split_to(len).freeze())
    }

    pub(crate) async fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        self.stream.write_all(bytes).await?;
        Ok(())
    }

    pub async fn write_reply(&mut self, reply: &Reply) -> Result<()> {
        if let Some(bytes) = reply.as_contiguous() {
            return self.write_all(bytes).await;
        }
        let mut slices = reply.io_slices();
        let mut remaining = &mut slices[..];
        while !remaining.is_empty() {
            let n = self.stream.write_vectored(remaining).await?;
            if n == 0 {
                bail!("Connection closed while writing");
            }
            IoSlice::advance_slices(&mut remaining, n);
        }
        Ok(())
    }

    pub async fn write_value(&mut self, value: &Value) -> Result<()> {
        let mut buf = Vec::new();
        encode_into(value, &mut buf);
        self.stream.write_all(&buf).await?;
        Ok(())
    }
}
