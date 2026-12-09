//! A client or replica TCP connection: buffered request reads and reply writes.

use std::io::IoSlice;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::{bail, ensure, Context, Result};
use bytes::{Buf, Bytes, BytesMut};
use resp::Value;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{tcp, TcpStream},
};

use super::io_threads::clock;

use super::reply::Reply;
use super::request::{Request, RequestParser};
use super::resp::{encode_into, find_crlf};

/// Initial and minimum free space for a read buffer. Matches Redis'
/// `PROTO_IOBUF_LEN`.
const READ_BUFFER_SIZE: usize = 16 * 1024;

/// Unparsed bytes read ahead of the requests being run, beyond which
/// `read_ahead` stops reading, so a client cannot make the server buffer
/// without bound. A client blocked in a command that sends this much more
/// is disconnected, as Redis does past `client-query-buffer-limit`: a
/// close behind those bytes could not be seen.
pub const MAX_READ_AHEAD: usize = 16 * 1024 * 1024;

pub struct Connection {
    stream: TcpStream,
    input: Input,
}

/// What a connection has read but not yet returned.
struct Input {
    buffer: BytesMut,
    parser: RequestParser,
    /// Bytes of empty arrays consumed by a `read_requests` call that has not
    /// returned yet. Kept here so cancelling the call loses no count.
    skipped: usize,
    /// Set to [`clock`] whenever bytes arrive, once tracked.
    heard: Option<Arc<AtomicU64>>,
}

/// The reading end of a [`Connection`], which can read while its
/// [`Writer`] writes.
pub struct Reader<'a> {
    stream: tcp::ReadHalf<'a>,
    input: &'a mut Input,
}

/// The writing end of a [`Connection`].
pub struct Writer<'a> {
    stream: tcp::WriteHalf<'a>,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        Connection {
            stream,
            input: Input {
                buffer: BytesMut::with_capacity(READ_BUFFER_SIZE),
                parser: RequestParser::default(),
                skipped: 0,
                heard: None,
            },
        }
    }

    /// Split into ends that can read and write at the same time.
    pub fn split(&mut self) -> (Reader<'_>, Writer<'_>) {
        let (read, write) = self.stream.split();
        (
            Reader {
                stream: read,
                input: &mut self.input,
            },
            Writer { stream: write },
        )
    }

    /// Cancel-safe.
    async fn fill_buffer(&mut self) -> Result<()> {
        self.input.fill(&mut self.stream).await
    }

    /// Read more bytes into the buffer, for `read_requests` to parse later,
    /// so a close is noticed while earlier requests still run. Never
    /// completes once the buffer is full. Cancel-safe.
    ///
    /// # Errors
    /// Returns an error once the peer closes the connection or it fails.
    pub async fn read_ahead(&mut self) -> Result<()> {
        self.input.read_ahead(&mut self.stream).await
    }

    /// Whether `MAX_READ_AHEAD` bytes are buffered.
    pub fn read_ahead_full(&self) -> bool {
        self.input.full()
    }

    /// Complete once the peer closes the connection or it fails, keeping
    /// what it sends meanwhile for `read_requests`, or once the buffer is
    /// full. Cancel-safe.
    pub async fn closed(&mut self) {
        while !self.read_ahead_full() && self.read_ahead().await.is_ok() {}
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
        self.input.read_requests(&mut self.stream, out).await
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
            let newlines = self
                .input
                .buffer
                .iter()
                .take_while(|&&b| b == b'\n')
                .count();
            self.input.buffer.advance(newlines);
            if let Some(end) = find_crlf(&self.input.buffer) {
                let line = self.input.buffer.split_to(end + 2);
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
        while self.input.buffer.len() < len {
            self.input.buffer.reserve(len - self.input.buffer.len());
            self.fill_buffer().await?;
        }
        Ok(self.input.buffer.split_to(len).freeze())
    }

    pub(crate) async fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        self.stream.write_all(bytes).await?;
        Ok(())
    }

    pub async fn write_reply(&mut self, reply: &Reply) -> Result<()> {
        write_reply(&mut self.stream, reply).await
    }

    pub async fn write_value(&mut self, value: &Value) -> Result<()> {
        let mut buf = Vec::new();
        encode_into(value, &mut buf);
        self.stream.write_all(&buf).await?;
        Ok(())
    }
}

impl Input {
    /// Cancel-safe.
    async fn fill(&mut self, stream: &mut (impl AsyncRead + Unpin)) -> Result<()> {
        // Reclaims consumed space at the front before growing, once the
        // previous batch's requests (which share that memory) are dropped.
        self.buffer.reserve(READ_BUFFER_SIZE);
        if stream.read_buf(&mut self.buffer).await? == 0 {
            bail!("Connection closed")
        }
        if let Some(heard) = &self.heard {
            heard.store(clock(), Ordering::Relaxed);
        }
        Ok(())
    }

    /// See [`Connection::read_ahead`].
    async fn read_ahead(&mut self, stream: &mut (impl AsyncRead + Unpin)) -> Result<()> {
        if self.full() {
            std::future::pending::<()>().await;
        }
        self.fill(stream).await
    }

    fn full(&self) -> bool {
        self.buffer.len() >= MAX_READ_AHEAD
    }

    /// See [`Connection::read_requests`].
    async fn read_requests(
        &mut self,
        stream: &mut (impl AsyncRead + Unpin),
        out: &mut Vec<Request>,
    ) -> Result<usize> {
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
            self.fill(stream).await?;
        }
    }
}

impl Reader<'_> {
    /// See [`Connection::read_requests`]. Cancel-safe.
    ///
    /// # Errors
    /// Returns an error if the connection closes or fails, or for malformed RESP.
    pub async fn read_requests(&mut self, out: &mut Vec<Request>) -> Result<usize> {
        self.input.read_requests(&mut self.stream, out).await
    }

    /// See [`Connection::read_ahead`]. Cancel-safe.
    ///
    /// # Errors
    /// Returns an error once the peer closes the connection or it fails.
    pub async fn read_ahead(&mut self) -> Result<()> {
        self.input.read_ahead(&mut self.stream).await
    }

    /// Whether `MAX_READ_AHEAD` bytes are buffered.
    pub fn read_ahead_full(&self) -> bool {
        self.input.full()
    }

    /// From now on, set `heard` to [`clock`] whenever bytes arrive, even
    /// ones that make no request, such as a keepalive newline.
    pub fn track_reads(&mut self, heard: Arc<AtomicU64>) {
        self.input.heard = Some(heard);
    }
}

impl Writer<'_> {
    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        self.stream.write_all(bytes).await?;
        Ok(())
    }

    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_reply(&mut self, reply: &Reply) -> Result<()> {
        write_reply(&mut self.stream, reply).await
    }
}

async fn write_reply(stream: &mut (impl AsyncWrite + Unpin), reply: &Reply) -> Result<()> {
    if let Some(bytes) = reply.as_contiguous() {
        stream.write_all(bytes).await?;
        return Ok(());
    }
    let mut slices = reply.io_slices();
    let mut remaining = &mut slices[..];
    while !remaining.is_empty() {
        let n = stream.write_vectored(remaining).await?;
        if n == 0 {
            bail!("Connection closed while writing");
        }
        IoSlice::advance_slices(&mut remaining, n);
    }
    Ok(())
}
