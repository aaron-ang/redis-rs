//! A client or replica TCP connection: buffered request reads and reply writes.

use std::io::IoSlice;

use anyhow::{bail, Result};
use bytes::BytesMut;
use resp::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use super::reply::Reply;
use super::request::{Request, RequestParser};
use super::resp::encode_into;

/// Initial and minimum free space for a read buffer.
const READ_BUFFER_SIZE: usize = 16 * 1024;

pub struct Connection {
    pub(super) stream: TcpStream,
    buffer: BytesMut,
    parser: RequestParser,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        Connection {
            stream,
            buffer: BytesMut::with_capacity(READ_BUFFER_SIZE),
            parser: RequestParser::default(),
        }
    }

    /// Read more bytes from the socket straight into `buffer`. Cancel-safe.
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
    /// from the socket until at least one is available. Cancel-safe: the
    /// buffer only changes after a read completes.
    ///
    /// # Errors
    /// Returns an error if the connection closes or fails, or for malformed
    /// RESP (after the requests before it have been returned).
    pub async fn read_requests(&mut self, out: &mut Vec<Request>) -> Result<()> {
        // Drop the previous batch first so its buffer memory can be reused.
        out.clear();
        loop {
            self.parser.split(&mut self.buffer, out)?;
            if !out.is_empty() {
                return Ok(());
            }
            self.fill_buffer().await?;
        }
    }

    pub(crate) async fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        self.stream.write_all(bytes).await?;
        Ok(())
    }

    /// Write `reply`, sending shared values straight from the store.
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

    pub async fn flush(&mut self) -> Result<()> {
        self.stream.flush().await?;
        Ok(())
    }
}
