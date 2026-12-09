//! A client or replica TCP connection: buffered request reads and reply writes.

use std::io::IoSlice;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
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

/// `MAX_READ_AHEAD` for a client that has not authenticated, which only
/// one request is parsed for at a time. Far enough below
/// `UNAUTHENTICATED_QUERY_BUFFER` that a read which starts below it cannot
/// pass that limit, so a client is not closed for sending small requests
/// faster than they are answered, which Redis allows. One that does not
/// read its replies stops being read here, as an authenticated one does at
/// `MAX_READ_AHEAD`; Redis would close it for the replies it holds.
const UNAUTHENTICATED_READ_AHEAD: usize = 256 * 1024;

/// A connection passed its query buffer limit, so it is closed at once,
/// without a reply and without running the requests it had buffered.
#[derive(Debug, thiserror::Error)]
#[error("Closing client that reached max query buffer length")]
pub struct QueryBufferLimit;

/// Caps on what a peer may make the server buffer, as Redis'
/// `proto-max-bulk-len` and `client-query-buffer-limit`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InputLimits {
    /// Longest argument a request may declare. A longer one is a protocol
    /// error, reported before its bytes arrive.
    pub max_bulk_len: usize,
    /// Most bytes a connection may hold unparsed, plus the arguments of
    /// the commands it has queued in `MULTI`. The connection is closed,
    /// without a reply, once a read takes it past this.
    pub query_buffer: usize,
}

impl InputLimits {
    /// No limits, for a link the server trusts, such as a replica's link
    /// to its leader. Redis exempts that link too.
    pub const UNLIMITED: Self = Self {
        max_bulk_len: usize::MAX,
        query_buffer: usize::MAX,
    };
}

impl Default for InputLimits {
    /// Redis' defaults.
    fn default() -> Self {
        Self {
            max_bulk_len: 512 * 1024 * 1024,
            query_buffer: 1024 * 1024 * 1024,
        }
    }
}

/// Most bytes a client that has not authenticated may hold unparsed,
/// whatever [`InputLimits::query_buffer`] is, as in Redis'
/// `readQueryFromClient`.
const UNAUTHENTICATED_QUERY_BUFFER: usize = 1024 * 1024;

/// What the command thread tells the reader of a client connection, which
/// may run on an I/O thread.
#[derive(Debug)]
pub struct ClientState {
    /// Bytes of the arguments the client has queued in `MULTI`. They
    /// count against the query buffer limit.
    queued: AtomicUsize,
    /// The client has authenticated, or need not. Until it has, its input
    /// is held to Redis' tighter limits.
    authenticated: AtomicBool,
}

impl ClientState {
    #[must_use]
    pub fn new(authenticated: bool) -> Self {
        Self {
            queued: AtomicUsize::new(0),
            authenticated: AtomicBool::new(authenticated),
        }
    }

    /// Set the bytes of the arguments queued in `MULTI`.
    pub fn set_queued(&self, bytes: usize) {
        self.queued.store(bytes, Ordering::Relaxed);
    }

    fn queued(&self) -> usize {
        self.queued.load(Ordering::Relaxed)
    }

    /// Set whether the client has authenticated, before the reply that
    /// ends the batch which did so is sent, so the reader sees it before
    /// it parses the next batch.
    pub fn set_authenticated(&self, authenticated: bool) {
        self.authenticated.store(authenticated, Ordering::Relaxed);
    }

    #[must_use]
    pub fn authenticated(&self) -> bool {
        self.authenticated.load(Ordering::Relaxed)
    }
}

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
    /// See [`InputLimits::query_buffer`].
    query_buffer: usize,
    /// Set by the command thread. The bytes queued in `MULTI` count
    /// against `query_buffer`.
    state: Arc<ClientState>,
    /// A read went past `query_buffer`, so no more requests are returned.
    over_limit: bool,
    /// Batches an I/O thread has handed to the command thread that have
    /// not finished running. While any are out, the bytes queued may be
    /// about to drop (for `EXEC`), so only the buffer is checked; the
    /// command thread checks the queue itself as it grows.
    batches_out: usize,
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
    /// A connection without input limits, such as a replica's link to its leader.
    pub fn new(stream: TcpStream) -> Self {
        Self::build(
            stream,
            RequestParser::default(),
            InputLimits::UNLIMITED,
            Arc::new(ClientState::new(true)),
        )
    }

    /// A client connection that enforces `limits`, and Redis' tighter
    /// ones while `state` says the client has not authenticated, counting
    /// the bytes queued in `state` against its query buffer limit.
    pub fn with_limits(stream: TcpStream, limits: InputLimits, state: Arc<ClientState>) -> Self {
        let parser = RequestParser::new(limits.max_bulk_len);
        Self::build(stream, parser, limits, state)
    }

    fn build(
        stream: TcpStream,
        parser: RequestParser,
        limits: InputLimits,
        state: Arc<ClientState>,
    ) -> Self {
        Connection {
            stream,
            input: Input {
                buffer: BytesMut::with_capacity(READ_BUFFER_SIZE),
                parser,
                skipped: 0,
                heard: None,
                query_buffer: limits.query_buffer,
                state,
                over_limit: false,
                batches_out: 0,
            },
        }
    }

    /// What the command thread tells this connection's reader.
    pub fn state(&self) -> &ClientState {
        &self.input.state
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

    /// Whether `MAX_READ_AHEAD` bytes are buffered, or, for a client that
    /// has not authenticated, `UNAUTHENTICATED_READ_AHEAD`.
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
    ///
    /// # Errors
    /// Fails, as every later call does, once the bytes held pass the query
    /// buffer limit, as Redis checks after each read.
    async fn fill(&mut self, stream: &mut (impl AsyncRead + Unpin)) -> Result<()> {
        self.check_limit()?;
        // Reclaims consumed space at the front before growing, once the
        // previous batch's requests (which share that memory) are dropped.
        self.buffer.reserve(READ_BUFFER_SIZE);
        if stream.read_buf(&mut self.buffer).await? == 0 {
            bail!("Connection closed")
        }
        if let Some(heard) = &self.heard {
            heard.store(clock(), Ordering::Relaxed);
        }
        self.update_limit();
        self.check_limit()
    }

    /// Set `over_limit` if the bytes held pass the query buffer limit, or,
    /// for a client that has not authenticated, Redis' tighter one.
    fn update_limit(&mut self) {
        // Both may change while a batch runs: the queue may empty, and the
        // client may authenticate, so neither is held against it then.
        let (queued, limit) = if self.batches_out == 0 {
            let limit = if self.state.authenticated() {
                self.query_buffer
            } else {
                self.query_buffer.min(UNAUTHENTICATED_QUERY_BUFFER)
            };
            (self.state.queued(), limit)
        } else {
            (0, self.query_buffer)
        };
        self.over_limit |= self.buffer.len().saturating_add(queued) > limit;
    }

    fn check_limit(&self) -> Result<()> {
        if self.over_limit {
            return Err(QueryBufferLimit.into());
        }
        Ok(())
    }

    /// See [`Connection::read_ahead`].
    async fn read_ahead(&mut self, stream: &mut (impl AsyncRead + Unpin)) -> Result<()> {
        // Before waiting on a full buffer, so a limit passed while a batch
        // ran is still reported.
        self.check_limit()?;
        if self.full() {
            std::future::pending::<()>().await;
        }
        self.fill(stream).await
    }

    fn full(&self) -> bool {
        let max = if self.state.authenticated() {
            MAX_READ_AHEAD
        } else {
            UNAUTHENTICATED_READ_AHEAD
        };
        self.buffer.len() >= max
    }

    /// See [`Connection::read_requests`].
    async fn read_requests(
        &mut self,
        stream: &mut (impl AsyncRead + Unpin),
        out: &mut Vec<Request>,
    ) -> Result<usize> {
        // Drop the previous batch first so its buffer memory can be reused.
        out.clear();
        // Requests buffered before the limit was passed are not run either.
        self.check_limit()?;
        self.parser.set_authenticated(self.state.authenticated());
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

    /// Whether `MAX_READ_AHEAD` bytes are buffered, or, for a client that
    /// has not authenticated, `UNAUTHENTICATED_READ_AHEAD`.
    pub fn read_ahead_full(&self) -> bool {
        self.input.full()
    }

    /// Whether the next batch may be parsed now. For a client that has not
    /// authenticated, only once the batches out have finished: Redis
    /// parses one request at a time for it, so a pipelined `AUTH` lifts
    /// the limits before the requests after it are parsed.
    pub fn may_parse(&self) -> bool {
        self.input.batches_out == 0 || self.input.state.authenticated()
    }

    /// Note that a batch went to the command thread, which may change the
    /// bytes queued in `MULTI` while it runs.
    pub fn batch_sent(&mut self) {
        self.input.batches_out += 1;
    }

    /// Note that the command thread finished a batch, so the bytes queued
    /// in `MULTI` it set are current once no other batch is out. Checks
    /// them with the buffer again then. Fails, as every later read does,
    /// if they pass the query buffer limit.
    ///
    /// # Errors
    /// Returns [`QueryBufferLimit`] once the limit is passed.
    pub fn batch_finished(&mut self) -> Result<()> {
        self.input.batches_out = self.input.batches_out.saturating_sub(1);
        self.input.update_limit();
        self.input.check_limit()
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};

    use super::{
        ClientState, Connection, InputLimits, UNAUTHENTICATED_QUERY_BUFFER,
        UNAUTHENTICATED_READ_AHEAD,
    };

    const LIMIT: usize = 1024 * 1024;

    /// A connection limited to `query_buffer`, the peer writing to it, and
    /// the state the command thread sets.
    async fn limited_to(
        query_buffer: usize,
        authenticated: bool,
    ) -> (Connection, TcpStream, Arc<ClientState>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let limits = InputLimits {
            max_bulk_len: 4 * LIMIT,
            query_buffer,
        };
        let state = Arc::new(ClientState::new(authenticated));
        let conn = Connection::with_limits(stream, limits, Arc::clone(&state));
        (conn, peer, state)
    }

    /// A connection limited to `LIMIT`, for a client that has authenticated.
    async fn limited() -> (Connection, TcpStream, Arc<ClientState>) {
        limited_to(LIMIT, true).await
    }

    /// Read ahead until `len` bytes are buffered, or a read fails.
    async fn buffer(conn: &mut Connection, len: usize) -> anyhow::Result<()> {
        while conn.input.buffer.len() < len {
            conn.split().0.read_ahead().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn queued_bytes_count_only_once_the_batches_finish() {
        let (mut conn, mut peer, state) = limited().await;
        state.set_queued(LIMIT - 1000);
        conn.split().0.batch_sent();
        // The batch out may run EXEC, so the stale queue does not count.
        let partial = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$400000\r\n";
        peer.write_all(partial).await.unwrap();
        peer.write_all(&[b'x'; 2000]).await.unwrap();
        buffer(&mut conn, partial.len() + 2000).await.unwrap();
        // It did: the queue is empty once the batch finishes.
        state.set_queued(0);
        conn.split().0.batch_finished().unwrap();
        peer.write_all(&[b'x'; 1000]).await.unwrap();
        buffer(&mut conn, partial.len() + 3000).await.unwrap();
    }

    #[tokio::test]
    async fn a_finished_batch_checks_the_queue_with_the_buffer() {
        let (mut conn, mut peer, state) = limited().await;
        conn.split().0.batch_sent();
        peer.write_all(&[b'*'; 2000]).await.unwrap();
        buffer(&mut conn, 2000).await.unwrap();
        // The batch queued commands that, with the buffer, pass the limit.
        state.set_queued(LIMIT - 1000);
        assert!(conn.split().0.batch_finished().is_err());
        let mut out = Vec::new();
        assert!(conn.read_requests(&mut out).await.is_err());
    }

    #[tokio::test]
    async fn an_unauthenticated_client_may_hold_only_one_mib() {
        // Its own reads stop well short of this, so it is filled as a
        // client that has authenticated, then checked as one that has not.
        for (authenticated, over) in [(true, false), (false, true)] {
            let (mut conn, mut peer, state) = limited_to(4 * LIMIT, true).await;
            let writer = tokio::spawn(async move {
                peer.write_all(&vec![b'x'; UNAUTHENTICATED_QUERY_BUFFER + 1])
                    .await
                    .unwrap();
                peer
            });
            buffer(&mut conn, UNAUTHENTICATED_QUERY_BUFFER + 1)
                .await
                .unwrap();
            state.set_authenticated(authenticated);
            let (mut reader, _) = conn.split();
            reader.batch_sent();
            assert_eq!(reader.batch_finished().is_err(), over);
            drop(writer.await.unwrap());
        }
    }

    #[tokio::test]
    async fn an_unauthenticated_client_is_read_one_batch_at_a_time() {
        let (mut conn, _peer, state) = limited_to(LIMIT, false).await;
        let (mut reader, _) = conn.split();
        assert!(reader.may_parse());
        reader.batch_sent();
        // The batch out may be an `AUTH` that lifts the limits.
        assert!(!reader.may_parse());
        reader.batch_finished().unwrap();
        assert!(reader.may_parse());
        // Once authenticated, the next batch is parsed while one runs.
        state.set_authenticated(true);
        reader.batch_sent();
        assert!(reader.may_parse());
    }

    #[tokio::test]
    async fn an_unauthenticated_client_reads_ahead_less_than_it_may_buffer() {
        let (mut conn, mut peer, state) = limited_to(4 * LIMIT, false).await;
        // Written alongside, as the socket holds less than this.
        let writer = tokio::spawn(async move {
            peer.write_all(&vec![b'x'; 2 * LIMIT]).await.unwrap();
            peer
        });
        while !conn.read_ahead_full() {
            conn.read_ahead().await.unwrap();
        }
        let held = conn.input.buffer.len();
        assert!((UNAUTHENTICATED_READ_AHEAD..UNAUTHENTICATED_QUERY_BUFFER).contains(&held));
        // Once authenticated, it reads on.
        state.set_authenticated(true);
        assert!(!conn.read_ahead_full());
        buffer(&mut conn, 2 * LIMIT).await.unwrap();
        drop(writer.await.unwrap());
    }
}
