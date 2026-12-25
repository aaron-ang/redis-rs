//! A client, replica or leader connection: buffered request reads and reply
//! writes.

use std::collections::VecDeque;
use std::io::IoSlice;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use bytes::{Buf, Bytes, BytesMut};
use smallvec::SmallVec;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

use crate::config::Live;

use super::io_threads;
use super::net_stats::{AtomicNetClass, NetClass, NetCounts};
use super::read_buffer::{self, READ_BUFFER_SIZE};
use super::reply::{Reply, PROTO_REPLY_CHUNK_BYTES};
use super::request::{Request, RequestParser};
use super::resp::{self, Proto, Value};
use super::socket::{self, Stream};

/// Unparsed bytes beyond which `read_ahead` stops reading, so a client that
/// pipelines faster than its requests run waits on the socket. A blocked or
/// paused client is read on past this: see `Input::read_ahead_limit`.
pub const MAX_READ_AHEAD: usize = 16 * 1024 * 1024;

/// `MAX_READ_AHEAD` before the client authenticates. Far enough below
/// `UNAUTHENTICATED_QUERY_BUFFER` that a read which starts below it cannot pass
/// that limit, so a client is not closed for sending small requests faster than
/// they are answered.
const UNAUTHENTICATED_READ_AHEAD: usize = 256 * 1024;

/// The client is closed without a reply, and the requests it had buffered do
/// not run.
#[derive(Debug, thiserror::Error)]
#[error("Closing client that reached max query buffer length")]
pub struct QueryBufferLimit;

/// Redis' `proto-max-bulk-len` and `client-query-buffer-limit`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InputLimits {
    /// A longer argument is refused as soon as its length arrives.
    pub max_bulk_len: usize,
    /// Covers the unparsed bytes and the arguments queued in `MULTI`.
    pub query_buffer: usize,
}

impl InputLimits {
    /// For a link the server trusts, such as a replica's to its leader.
    pub const UNLIMITED: Self = Self {
        max_bulk_len: usize::MAX,
        query_buffer: usize::MAX,
    };
}

impl Default for InputLimits {
    fn default() -> Self {
        Self {
            max_bulk_len: 512 * 1024 * 1024,
            query_buffer: 1024 * 1024 * 1024,
        }
    }
}

/// Caps [`InputLimits::query_buffer`] before the client authenticates, as in
/// Redis' `readQueryFromClient`.
const UNAUTHENTICATED_QUERY_BUFFER: usize = 1024 * 1024;

/// Reply bytes that may wait before the client authenticates: Redis' 16 KiB
/// reply buffer. A reply that does not fit goes to Redis' reply list, whose
/// first block is already past the 1024 bytes `checkClientOutputBufferLimits`
/// allows. The buffer empties only once the socket has taken all of it, so
/// replies add up across reads.
const UNAUTHENTICATED_OUTPUT_BUFFER: usize = 16 * 1024;

/// A client passed [`UNAUTHENTICATED_OUTPUT_BUFFER`]. It is closed without the
/// reply that passed it.
#[derive(Debug, thiserror::Error)]
#[error("Client closed for overcoming of output buffer limits")]
pub struct OutputBufferLimit;

/// Shared by the command thread and the reader of a client connection, which
/// may run on an I/O thread.
#[derive(Debug)]
pub struct ClientState {
    /// Argument bytes queued in `MULTI`, which count against the query buffer
    /// limit.
    queued: AtomicUsize,
    /// True also if the client need not authenticate.
    authenticated: AtomicBool,
    /// By [`io_threads::clock`]. Even part of a request or reply counts.
    last_io: AtomicU64,
    net: OnceLock<Arc<NetCounts>>,
    reads: AtomicNetClass,
    writes: AtomicNetClass,
}

impl ClientState {
    #[must_use]
    pub fn new(authenticated: bool) -> Self {
        Self {
            queued: AtomicUsize::new(0),
            authenticated: AtomicBool::new(authenticated),
            last_io: AtomicU64::new(io_threads::clock()),
            net: OnceLock::new(),
            reads: AtomicNetClass::new(NetClass::Uncounted),
            writes: AtomicNetClass::new(NetClass::Uncounted),
        }
    }

    /// Does nothing if the bytes are counted already.
    pub fn count_net(&self, counts: Arc<NetCounts>, class: NetClass) {
        if self.net.set(counts).is_ok() {
            self.reads.replace(class);
            self.writes.replace(class);
        }
    }

    pub fn count_writes_as(&self, class: NetClass) {
        self.writes.replace(class);
    }

    /// Also moves the `buffered` bytes, read but not yet consumed, to `class`.
    fn count_reads_as(&self, class: NetClass, buffered: usize) {
        let was = self.reads.replace(class);
        if let Some(counts) = self.net.get() {
            counts.reclass_read(was, class, buffered);
        }
    }

    fn read(&self, bytes: usize) {
        self.touch();
        if let Some(counts) = self.net.get() {
            counts.read(self.reads.get(), bytes);
        }
    }

    fn wrote(&self, bytes: usize) {
        self.touch();
        if let Some(counts) = self.net.get() {
            counts.wrote(self.writes.get(), bytes);
        }
    }

    /// For a TLS client whose handshake began `ago`, as the handshake does not
    /// count as activity.
    pub fn idle_for(&self, ago: Duration) {
        let ago = u64::try_from(ago.as_nanos()).unwrap_or(u64::MAX);
        self.last_io
            .store(io_threads::clock().saturating_sub(ago), Ordering::Relaxed);
    }

    fn touch(&self) {
        self.last_io.store(io_threads::clock(), Ordering::Relaxed);
    }

    #[must_use]
    pub fn since_io(&self) -> Duration {
        Duration::from_nanos(
            io_threads::clock().saturating_sub(self.last_io.load(Ordering::Relaxed)),
        )
    }

    pub fn set_queued(&self, bytes: usize) {
        self.queued.store(bytes, Ordering::Relaxed);
    }

    fn queued(&self) -> usize {
        self.queued.load(Ordering::Relaxed)
    }

    /// Call before sending the reply that ends the batch which authenticated
    /// the client, so the reader sees it before it parses the next batch.
    pub fn set_authenticated(&self, authenticated: bool) {
        self.authenticated.store(authenticated, Ordering::Relaxed);
    }

    #[must_use]
    pub fn authenticated(&self) -> bool {
        self.authenticated.load(Ordering::Relaxed)
    }
}

pub struct Connection {
    stream: Stream,
    input: Input,
    /// Output the socket would not take yet, sent before any other write and
    /// while reading. Writes do not wait, as Redis keeps running a client whose
    /// output waits.
    unsent: Unsent,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.stream.close_notify();
    }
}

#[derive(Default)]
struct Unsent {
    /// Held by reference where the reply did so, so a client that asks for a
    /// large value many times without reading it holds no copies.
    chunks: VecDeque<Bytes>,
    /// The length of each part in `chunks`: the first in full, though the
    /// socket may have taken some of it.
    parts: VecDeque<usize>,
    /// Bytes of the first of `parts` the socket has taken.
    head_sent: usize,
    /// The sum of `parts`.
    total: usize,
    /// `total`, for output limits and `CLIENT LIST`. As in Redis, a part counts
    /// in full until all of it is written.
    counted: Arc<AtomicUsize>,
}

impl Unsent {
    fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    /// Keep `chunks`, what is left of some output after the socket took its
    /// first `sent` bytes. `parts` covers that output from its start.
    fn keep(&mut self, chunks: Vec<Bytes>, parts: &[usize], sent: usize) {
        self.chunks
            .extend(chunks.into_iter().filter(|chunk| !chunk.is_empty()));
        let mut skip = sent;
        for &part in parts {
            if skip >= part {
                skip -= part;
                continue;
            }
            if self.parts.is_empty() {
                self.head_sent = skip;
            }
            self.parts.push_back(part);
            self.total += part;
            skip = 0;
        }
        self.publish();
    }

    fn advance(&mut self, mut n: usize) {
        let mut taken = n;
        while let Some(chunk) = self.chunks.front_mut() {
            if taken < chunk.len() {
                chunk.advance(taken);
                break;
            }
            taken -= chunk.len();
            self.chunks.pop_front();
        }
        while let Some(&part) = self.parts.front() {
            let left = part - self.head_sent;
            if n < left {
                self.head_sent += n;
                break;
            }
            n -= left;
            self.parts.pop_front();
            self.total -= part;
            self.head_sent = 0;
        }
        self.publish();
    }

    fn publish(&self) {
        self.counted.store(self.total, Ordering::Release);
    }
}

fn skip_chunks(chunks: impl IntoIterator<Item = Bytes>, mut skip: usize) -> Vec<Bytes> {
    let mut kept = Vec::new();
    for chunk in chunks {
        if skip >= chunk.len() {
            skip -= chunk.len();
            continue;
        }
        kept.push(chunk.slice(skip..));
        skip = 0;
    }
    kept
}

struct Input {
    buffer: BytesMut,
    parser: RequestParser,
    /// Bytes of empty arrays consumed by a `read_requests` call still under
    /// way. Kept here so cancelling the call loses no count.
    skipped: usize,
    heard: Option<Arc<AtomicU64>>,
    read_count: Option<Arc<AtomicU64>>,
    query_buffer: usize,
    /// Set for a client: `proto-max-bulk-len` is read here before each parse.
    live: Option<Arc<Live>>,
    state: Arc<ClientState>,
    /// Once set, every read fails.
    over_limit: bool,
    /// The bytes of each batch the command thread has not finished, oldest
    /// first. While any are out and the client is not waiting, an `EXEC` may be
    /// about to empty the `MULTI` queue, so only the buffer is checked. The
    /// command thread checks the queue itself as it grows.
    batches_out: VecDeque<usize>,
    /// The latest batch out may change the limits, so the next is not parsed
    /// until it finishes.
    limits_may_change: bool,
    /// Before the client authenticates: the bytes left of the input Redis would
    /// have read in one go with the request being answered. Redis writes only
    /// between reads, so the replies to one read wait together.
    read_left: usize,
    /// The reads Redis would have made after that one, each of at most
    /// `READ_BUFFER_SIZE`, as Redis' `readlen`. Requests that arrived apart are
    /// thus not counted as read together, though they wait to be parsed
    /// together.
    later_reads: VecDeque<usize>,
    /// Reply bytes to the requests of that read, and to earlier ones while
    /// replies wait for the socket. Held to [`UNAUTHENTICATED_OUTPUT_BUFFER`].
    read_replies: usize,
    output_pending: bool,
    /// While the client is blocked or paused, the bytes of the requests after
    /// the waiting one in its batch: see `Input::unrun_held`.
    waiting: Option<usize>,
    /// On the direct path, those bytes for the request about to run, used if it
    /// waits.
    unrun: usize,
}

/// The requests after such a one must be parsed with the limits it leaves.
fn may_authenticate(request: &Request) -> bool {
    let name = request.name();
    name.eq_ignore_ascii_case(b"auth") || name.eq_ignore_ascii_case(b"hello")
}

pub struct Reader<'a> {
    stream: socket::ReadHalf<'a>,
    input: &'a mut Input,
}

pub struct Writer<'a> {
    stream: socket::WriteHalf<'a>,
    state: Arc<ClientState>,
}

/// Records in `state` each write that takes bytes.
struct Touching<'a, W> {
    write: &'a mut W,
    state: &'a ClientState,
}

impl<'a, W> Touching<'a, W> {
    fn new(write: &'a mut W, state: &'a ClientState) -> Self {
        Self { write, state }
    }

    fn noted(&self, written: Poll<std::io::Result<usize>>) -> Poll<std::io::Result<usize>> {
        if let Poll::Ready(Ok(n @ 1..)) = written {
            self.state.wrote(n);
        }
        written
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for Touching<'_, W> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let written = Pin::new(&mut *this.write).poll_write(cx, buf);
        this.noted(written)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let written = Pin::new(&mut *this.write).poll_write_vectored(cx, bufs);
        this.noted(written)
    }

    fn is_write_vectored(&self) -> bool {
        self.write.is_write_vectored()
    }

    /// Counts as activity, as for TLS it writes what the stream held. It runs
    /// only next to a write, or while the stream holds bytes, so it never hides
    /// that the socket was idle.
    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let flushed = Pin::new(&mut *this.write).poll_flush(cx);
        if let Poll::Ready(Ok(())) = flushed {
            this.state.touch();
        }
        flushed
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut *self.get_mut().write).poll_shutdown(cx)
    }
}

/// Cancel-safe: what was written is gone from `unsent`. The flush sends what a
/// TLS stream holds.
async fn write_unsent(write: &mut (impl AsyncWrite + Unpin), unsent: &mut Unsent) -> Result<()> {
    while !unsent.is_empty() {
        let slices: SmallVec<[IoSlice<'_>; 64]> = unsent
            .chunks
            .iter()
            .take(64)
            .map(|chunk| IoSlice::new(chunk))
            .collect();
        let n = write.write_vectored(&slices).await?;
        drop(slices);
        if n == 0 {
            bail!("Connection closed while writing");
        }
        unsent.advance(n);
    }
    write.flush().await?;
    Ok(())
}

impl Connection {
    /// Without input limits, as for a replica's link to its leader.
    pub fn new(stream: impl Into<Stream>) -> Self {
        Self::build(
            stream.into(),
            RequestParser::default(),
            InputLimits::UNLIMITED,
            Arc::new(ClientState::new(true)),
        )
    }

    /// For a client: enforces the limits in `live`, and tighter ones while
    /// `state` says it has not authenticated. For when a new
    /// `proto-max-bulk-len` applies, see [`RequestParser::split`].
    pub fn with_limits(
        stream: impl Into<Stream>,
        live: Arc<Live>,
        state: Arc<ClientState>,
    ) -> Self {
        let limits = live.input_limits();
        let parser = RequestParser::new(limits.max_bulk_len);
        let mut conn = Self::build(stream.into(), parser, limits, state);
        conn.input.live = Some(live);
        conn
    }

    fn build(
        stream: Stream,
        parser: RequestParser,
        limits: InputLimits,
        state: Arc<ClientState>,
    ) -> Self {
        Connection {
            stream,
            input: Input {
                buffer: BytesMut::new(),
                parser,
                skipped: 0,
                heard: None,
                read_count: None,
                query_buffer: limits.query_buffer,
                live: None,
                state,
                over_limit: false,
                batches_out: VecDeque::new(),
                limits_may_change: false,
                read_left: 0,
                later_reads: VecDeque::new(),
                read_replies: 0,
                output_pending: false,
                waiting: None,
                unrun: 0,
            },
            unsent: Unsent::default(),
        }
    }

    pub fn state(&self) -> &ClientState {
        &self.input.state
    }

    #[must_use]
    pub fn shared_state(&self) -> Arc<ClientState> {
        Arc::clone(&self.input.state)
    }

    /// Each part counts in full until the socket has taken all of it.
    #[must_use]
    pub fn unsent_len(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.unsent.counted)
    }

    pub fn split(&mut self) -> (Reader<'_>, Writer<'_>) {
        let state = Arc::clone(&self.input.state);
        let (read, write) = self.stream.split();
        (
            Reader {
                stream: read,
                input: &mut self.input,
            },
            Writer {
                stream: write,
                state,
            },
        )
    }

    /// Cancel-safe.
    async fn fill_buffer(&mut self) -> Result<()> {
        self.input.fill(&mut self.stream).await
    }

    /// Buffer more bytes for `read_requests`, so a close is noticed while
    /// earlier requests still run. Never completes once the buffer is full.
    /// Cancel-safe.
    ///
    /// # Errors
    /// Returns an error once the peer closes the connection or it fails.
    pub async fn read_ahead(&mut self) -> Result<()> {
        self.input.read_ahead(&mut self.stream).await
    }

    pub fn read_ahead_full(&self) -> bool {
        self.input.full()
    }

    /// Whether the client is blocked or paused, which changes how far it is
    /// read and what counts against its limit: see `Input::read_ahead_limit`.
    pub fn set_waiting(&mut self, waiting: bool) {
        let unrun = self.input.unrun;
        self.input.set_waiting(waiting.then_some(unrun));
    }

    /// The bytes of the requests after the one about to run in its batch, for
    /// [`set_waiting`](Self::set_waiting) to count.
    pub fn set_unrun(&mut self, unrun: usize) {
        self.input.unrun = unrun;
    }

    #[must_use]
    pub fn buffered(&self) -> usize {
        self.input.buffer.len() + self.input.skipped
    }

    /// Complete once the peer closes the connection, it fails, or the buffer
    /// fills, which it never does while the client is waiting (see
    /// `Input::read_ahead_limit`). Meanwhile keeps what the peer sends for
    /// `read_requests`, and writes `unsent`. Cancel-safe.
    pub async fn closed(&mut self) {
        while self.has_unsent() && !self.read_ahead_full() {
            let state = Arc::clone(&self.input.state);
            let (mut read, mut write) = self.stream.split();
            let mut write = Touching::new(&mut write, &state);
            let written = write_unsent(&mut write, &mut self.unsent);
            let failed = tokio::select! {
                biased;
                written = written => written.is_err(),
                read = self.input.read_ahead(&mut read) => read.is_err(),
            };
            if failed {
                return;
            }
        }
        while !self.read_ahead_full() && self.read_ahead().await.is_ok() {}
    }

    /// Replace `out` with the requests [`RequestParser::split`] splits off,
    /// waiting for at least one, and return the bytes consumed, including
    /// skipped empty arrays. Each `offset` counts from the start of those
    /// bytes. Cancel-safe: the buffer only changes after a read completes.
    ///
    /// # Errors
    /// Returns an error if the connection closes or fails, or for malformed
    /// RESP, once the requests before it have been returned.
    pub async fn read_requests(&mut self, out: &mut Vec<Request>) -> Result<usize> {
        while self.has_unsent() {
            let state = Arc::clone(&self.input.state);
            self.input.output_pending = true;
            let (mut read, mut write) = self.stream.split();
            let mut write = Touching::new(&mut write, &state);
            let written = write_unsent(&mut write, &mut self.unsent);
            tokio::select! {
                // Writes first, so replies the socket can take now are not
                // counted as waiting.
                biased;
                written = written => written?,
                read = self.input.read_requests(&mut read, out) => return read,
            }
        }
        self.input.output_pending = false;
        self.input.read_requests(&mut self.stream, out).await
    }

    /// A TLS stream may hold encrypted replies, which only a write or flush
    /// sends.
    fn has_unsent(&self) -> bool {
        !self.unsent.is_empty() || self.stream.tls_pending()
    }

    async fn flush_unsent(&mut self) -> Result<()> {
        let mut write = Touching::new(&mut self.stream, &self.input.state);
        write_unsent(&mut write, &mut self.unsent).await
    }

    /// Does not wait: what the socket does not take is kept in `unsent`.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub fn write_now(&mut self, parts: &[Bytes]) -> Result<()> {
        let slices: Vec<IoSlice<'_>> = parts.iter().map(|part| IoSlice::new(part)).collect();
        self.write_slices_now(
            &slices,
            |sent| skip_chunks(parts.iter().cloned(), sent),
            || parts.iter().map(Bytes::len).collect(),
        )
    }

    fn write_reply_now(&mut self, reply: &Reply) -> Result<()> {
        self.write_slices_now(
            &reply.io_slices(),
            |sent| reply.chunks_after(sent),
            || reply.counted_parts(),
        )
    }

    /// `chunks` is given the bytes the socket took. It and `parts` are called
    /// only if some are left: see [`Unsent::keep`].
    fn write_slices_now(
        &mut self,
        slices: &[IoSlice<'_>],
        chunks: impl FnOnce(usize) -> Vec<Bytes>,
        parts: impl FnOnce() -> Vec<usize>,
    ) -> Result<()> {
        let mut copy = slices.to_vec();
        let mut remaining = &mut copy[..];
        let mut sent = 0;
        while self.unsent.is_empty() && !remaining.is_empty() {
            match self.stream.try_write_vectored(remaining) {
                Ok(0) => bail!("Connection closed while writing"),
                Ok(n) => {
                    self.input.state.wrote(n);
                    sent += n;
                    IoSlice::advance_slices(&mut remaining, n);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e.into()),
            }
        }
        if !remaining.is_empty() {
            self.unsent.keep(chunks(sent), &parts(), sent);
        }
        Ok(())
    }

    /// Read one line without its CRLF, such as a handshake reply. Leading `\n`s
    /// are skipped: a Redis leader sends them to keep the link alive while it
    /// prepares a snapshot.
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
            if let Some(end) = resp::find_crlf(&self.input.buffer) {
                let line = self.input.buffer.split_to(end + 2);
                return Ok(std::str::from_utf8(&line[..end])?.to_owned());
            }
            self.fill_buffer().await?;
        }
    }

    /// Read the `$<len>\r\n` header of an RDB transfer from a leader. The
    /// snapshot that follows has no trailing CRLF.
    ///
    /// # Errors
    /// Returns an error if the connection closes or the header is invalid.
    pub async fn read_rdb_len(&mut self) -> Result<usize> {
        let header = self.read_line().await?;
        let len = header
            .strip_prefix('$')
            .context("Expected an RDB transfer")?;
        ensure!(
            !len.starts_with("EOF:"),
            "EOF-marked ($EOF:) RDB transfers are not supported"
        );
        len.parse().context("Invalid RDB transfer length")
    }

    /// Read the snapshot that follows [`Connection::read_rdb_len`]. `progress`
    /// is given the connection, `len` and the bytes read so far, at once and
    /// after each read from the socket.
    ///
    /// # Errors
    /// Returns an error if the connection closes first.
    pub async fn read_rdb(
        &mut self,
        len: usize,
        mut progress: impl FnMut(&mut Self, u64, u64),
    ) -> Result<Bytes> {
        let mut report = |conn: &mut Self| {
            let read = conn.input.buffer.len().min(len) as u64;
            progress(conn, len as u64, read);
        };
        report(self);
        while self.input.buffer.len() < len {
            self.input.buffer.reserve(len - self.input.buffer.len());
            self.fill_buffer().await?;
            report(self);
        }
        Ok(self.input.buffer.split_to(len).freeze())
    }

    /// As [`Connection::read_rdb`], but writes the snapshot to `file` as it
    /// arrives.
    ///
    /// # Errors
    /// Returns an error if the connection closes first, or a write fails.
    pub async fn copy_rdb(
        &mut self,
        len: usize,
        file: &mut impl std::io::Write,
        mut progress: impl FnMut(u64, u64),
    ) -> Result<()> {
        let mut left = len;
        loop {
            let part = left.min(self.input.buffer.len());
            file.write_all(&self.input.buffer[..part])
                .context("Writing the RDB received from the leader")?;
            self.input.buffer.advance(part);
            left -= part;
            progress(len as u64, (len - left) as u64);
            if left == 0 {
                return Ok(());
            }
            self.fill_buffer().await?;
        }
    }

    /// Keep the link to a leader alive while a snapshot loads, as Redis'
    /// `replicationSendNewlineToMaster` does. Best effort: a newline the socket
    /// does not take is dropped, and a failure is left for the next read or
    /// write to find. Nothing is sent while output waits, which the newline
    /// would overtake.
    pub fn try_send_newline(&mut self) {
        if self.has_unsent() {
            return;
        }
        if let Ok(n @ 1..) = self.stream.try_write_vectored(&[IoSlice::new(b"\n")]) {
            self.input.state.wrote(n);
        }
    }

    pub(crate) async fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        self.flush_unsent().await?;
        let mut stream = Touching::new(&mut self.stream, &self.input.state);
        stream.write_all(bytes).await?;
        stream.flush().await?;
        Ok(())
    }

    /// Does not wait: what the socket does not take is kept in `unsent`.
    ///
    /// # Errors
    /// Returns [`OutputBufferLimit`], writing nothing, if a client that has not
    /// authenticated passes its limit; otherwise an error if the connection
    /// fails.
    pub fn write_reply(&mut self, reply: &Reply) -> Result<()> {
        self.input.count_reply(reply)?;
        self.write_reply_now(reply)
    }

    /// Wait for the socket to take `reply` and the output before it, as before
    /// a sync, whose snapshot is written past `unsent`.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_reply_waiting(&mut self, reply: &Reply) -> Result<()> {
        self.input.count_reply(reply)?;
        self.flush_unsent().await?;
        write_reply(
            &mut Touching::new(&mut self.stream, &self.input.state),
            reply,
        )
        .await
    }

    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn flush(&mut self) -> Result<()> {
        self.flush_unsent().await
    }

    /// In RESP2 always: an error or a command is the same in either protocol.
    pub async fn write_value(&mut self, value: &Value) -> Result<()> {
        let mut reply = Reply::default();
        reply.push_value(value, Proto::Resp2);
        self.flush_unsent().await?;
        write_reply(
            &mut Touching::new(&mut self.stream, &self.input.state),
            &reply,
        )
        .await
    }
}

impl Input {
    /// Cancel-safe. Once a read passes the query buffer limit, this and every
    /// later call fail.
    async fn fill(&mut self, stream: &mut (impl AsyncRead + Unpin)) -> Result<()> {
        self.check_limit()?;
        let mut read = match read_buffer::fill(stream, &mut self.buffer).await {
            // Most TLS peers close without a `close_notify`.
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => 0,
            read => read?,
        };
        if read == 0 {
            bail!("Connection closed")
        }
        self.state.read(read);
        if let Some(count) = &self.read_count {
            count.fetch_add(read as u64, Ordering::Relaxed);
        }
        if !self.state.authenticated() {
            while read > 0 {
                let part = read.min(READ_BUFFER_SIZE);
                self.later_reads.push_back(part);
                read -= part;
            }
        }
        if let Some(heard) = &self.heard {
            heard.store(io_threads::clock(), Ordering::Relaxed);
        }
        self.update_limit();
        self.check_limit()
    }

    fn update_limit(&mut self) {
        // A running batch may empty the queue or authenticate the client, so
        // neither is held against it then. A waiting batch can do neither.
        let (queued, limit) = if self.batches_out.is_empty() || self.waiting.is_some() {
            let limit = if self.state.authenticated() {
                self.query_buffer
            } else {
                self.query_buffer.min(UNAUTHENTICATED_QUERY_BUFFER)
            };
            (self.state.queued(), limit)
        } else {
            (0, self.query_buffer)
        };
        let held = self
            .buffer
            .len()
            .saturating_add(queued)
            .saturating_add(self.unrun_held());
        self.over_limit |= held > limit;
    }

    /// The bytes of the requests a waiting client has had split off but not
    /// run, which Redis would still hold in its query buffer: the rest of its
    /// batch, and the batches parsed ahead of it on the I/O-thread path.
    fn unrun_held(&self) -> usize {
        self.waiting.map_or(0, |unrun| {
            self.batches_out
                .iter()
                .skip(1)
                .fold(unrun, |held, &batch| held.saturating_add(batch))
        })
    }

    fn set_waiting(&mut self, waiting: Option<usize>) {
        self.waiting = waiting;
        self.update_limit();
    }

    fn check_limit(&self) -> Result<()> {
        if self.over_limit {
            return Err(QueryBufferLimit.into());
        }
        Ok(())
    }

    async fn read_ahead(&mut self, stream: &mut (impl AsyncRead + Unpin)) -> Result<()> {
        // Before waiting on a full buffer, so a limit passed while a batch ran
        // is still reported.
        self.check_limit()?;
        if self.full() {
            std::future::pending::<()>().await;
        }
        self.fill(stream).await
    }

    /// The unparsed bytes `read_ahead` reads up to. `None` for a blocked or
    /// paused client, which is read on until it passes its query buffer limit,
    /// as in Redis, so a close behind what it sends is still seen.
    fn read_ahead_limit(&self) -> Option<usize> {
        if self.waiting.is_some() {
            None
        } else if self.state.authenticated() {
            Some(MAX_READ_AHEAD)
        } else {
            Some(UNAUTHENTICATED_READ_AHEAD)
        }
    }

    fn full(&self) -> bool {
        self.read_ahead_limit()
            .is_some_and(|max| self.buffer.len() >= max)
    }

    async fn read_requests(
        &mut self,
        stream: &mut (impl AsyncRead + Unpin),
        out: &mut Vec<Request>,
    ) -> Result<usize> {
        // Drop the previous batch first so its buffer memory can be reused.
        out.clear();
        // Requests buffered before the limit was passed are not run either.
        self.check_limit()?;
        let authenticated = self.state.authenticated();
        self.parser.set_authenticated(authenticated);
        loop {
            // Read again after each wait, so a `CONFIG SET` made meanwhile
            // applies to the bytes that ended it.
            if let Some(live) = &self.live {
                self.parser.set_max_bulk_len(live.max_bulk_len());
            }
            let mut consumed = self.parser.split(&mut self.buffer, out)?;
            if !out.is_empty() {
                self.limits_may_change = self.parser.limits_may_change();
                if !authenticated {
                    self.count_request(consumed);
                    consumed += self.split_same_read(consumed, out);
                }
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
            // Redis' last read ends with what is buffered, the start of a
            // request at most, and it writes every reply before the next read.
            self.read_left = self.buffer.len();
            self.later_reads.clear();
            self.fill(stream).await?;
        }
    }

    /// Before the client authenticates, split off the requests Redis would have
    /// read with the first one and run in the same pass, up to one that may
    /// authenticate. Their offsets follow the `before` bytes already consumed.
    /// A malformed request among them is reported on the next call.
    fn split_same_read(&mut self, before: usize, out: &mut Vec<Request>) -> usize {
        let mut consumed = 0;
        while self.read_left > 0 && !out.last().is_some_and(may_authenticate) {
            let start = out.len();
            let mut read = self.buffer.split_to(self.read_left.min(self.buffer.len()));
            let split = self.parser.split(&mut read, out);
            self.limits_may_change |= self.parser.limits_may_change();
            read.unsplit(std::mem::take(&mut self.buffer));
            self.buffer = read;
            let Ok(more) = split else {
                break;
            };
            if more == 0 {
                break;
            }
            for request in &mut out[start..] {
                request.shift_offset(before + consumed);
            }
            self.count_request(more);
            consumed += more;
        }
        consumed
    }

    /// Follow a request of `consumed` bytes through the reads Redis would have
    /// made. If it ends in a later read, Redis would have written the replies
    /// before it first.
    fn count_request(&mut self, consumed: usize) {
        if consumed <= self.read_left {
            self.read_left -= consumed;
            return;
        }
        let mut rest = consumed - self.read_left;
        self.read_left = 0;
        while let Some(read) = self.later_reads.pop_front() {
            if rest <= read {
                self.read_left = read - rest;
                break;
            }
            rest -= read;
        }
        // Redis' reply buffer empties only if the socket took it all.
        if !self.output_pending {
            self.read_replies = 0;
        }
    }

    /// A client that the request itself authenticated has no limit either, as
    /// Redis checks after the command has run.
    fn count_reply(&mut self, reply: &Reply) -> Result<()> {
        if self.state.authenticated() {
            return Ok(());
        }
        self.read_replies = self.read_replies.saturating_add(reply.len());
        if self.read_replies > UNAUTHENTICATED_OUTPUT_BUFFER {
            return Err(OutputBufferLimit.into());
        }
        Ok(())
    }
}

impl Reader<'_> {
    /// See [`Connection::read_requests`]. Cancel-safe.
    ///
    /// # Errors
    /// Returns an error if the connection closes or fails, or for malformed
    /// RESP.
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

    /// See [`Connection::set_waiting`]. `waiting` is the bytes of the requests
    /// after the waiting one in the oldest batch out.
    pub fn set_waiting(&mut self, waiting: Option<usize>) {
        self.input.set_waiting(waiting);
    }

    /// A client that has not authenticated waits for the batches out, so a
    /// pipelined `AUTH` lifts the limits before the requests after it are
    /// parsed. So does one whose latest batch may change the limits, as with
    /// `CONFIG SET`.
    pub fn may_parse(&self) -> bool {
        self.input.batches_out.is_empty()
            || (self.input.state.authenticated() && !self.input.limits_may_change)
    }

    /// Until the batch finishes, the bytes queued in `MULTI` may change.
    pub fn batch_sent(&mut self, consumed: usize) {
        self.input.batches_out.push_back(consumed);
    }

    /// Check the limit again, as the bytes queued in `MULTI` are current once
    /// no other batch is out.
    ///
    /// # Errors
    /// Returns [`QueryBufferLimit`], as every later read does, once the limit
    /// is passed.
    pub fn batch_finished(&mut self) -> Result<()> {
        self.input.batches_out.pop_front();
        self.input.update_limit();
        self.input.check_limit()
    }

    /// While replies wait for the socket, a new read does not reset the count
    /// of their bytes.
    pub fn set_output_pending(&mut self, pending: bool) {
        self.input.output_pending = pending;
    }

    /// Call before writing `reply`.
    ///
    /// # Errors
    /// Returns [`OutputBufferLimit`] if a client that has not authenticated
    /// passes its limit.
    pub fn count_reply(&mut self, reply: &Reply) -> Result<()> {
        self.input.count_reply(reply)
    }

    /// Set `heard` to [`io_threads::clock`] whenever bytes arrive, even ones
    /// that make no request, such as a keepalive newline.
    pub fn track_reads(&mut self, heard: Arc<AtomicU64>) {
        self.input.heard = Some(heard);
    }

    pub fn count_reads(&mut self, count: Arc<AtomicU64>) {
        self.input.read_count = Some(count);
    }

    /// Includes the bytes buffered but not consumed yet, as Redis counts what
    /// it reads past a reply it read on its own.
    pub fn count_reads_as(&mut self, class: NetClass) {
        self.input
            .state
            .count_reads_as(class, self.input.buffer.len());
    }
}

impl Writer<'_> {
    pub fn count_writes_as(&self, class: NetClass) {
        self.state.count_writes_as(class);
    }

    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        let mut stream = Touching::new(&mut self.stream, &self.state);
        stream.write_all(bytes).await?;
        stream.flush().await?;
        Ok(())
    }

    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_reply(&mut self, reply: &Reply) -> Result<()> {
        write_reply(&mut Touching::new(&mut self.stream, &self.state), reply).await
    }

    /// If the socket takes only part of `reply`, tells `written` the length of
    /// each [counted part](Reply::counted_parts) as it is finished.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_reply_counted(
        &mut self,
        reply: &Reply,
        mut written: impl FnMut(usize),
    ) -> Result<()> {
        let mut stream = Touching::new(&mut self.stream, &self.state);
        // The usual reply, which fits in one part.
        if let Some(bytes) = reply.as_contiguous() {
            if bytes.len() <= PROTO_REPLY_CHUNK_BYTES {
                stream.write_all(bytes).await?;
                stream.flush().await?;
                return Ok(());
            }
        }
        let mut parts = None;
        // Bytes written past the parts already told.
        let mut sent = 0;
        let mut slices = reply.io_slices();
        let mut remaining = &mut slices[..];
        while !remaining.is_empty() {
            let n = stream.write_vectored(remaining).await?;
            if n == 0 {
                bail!("Connection closed while writing");
            }
            IoSlice::advance_slices(&mut remaining, n);
            if remaining.is_empty() {
                break;
            }
            sent += n;
            let parts = parts.get_or_insert_with(|| reply.counted_parts().into_iter().peekable());
            while let Some(part) = parts.next_if(|&part| part <= sent) {
                sent -= part;
                written(part);
            }
        }
        stream.flush().await?;
        Ok(())
    }
}

/// The flush sends what a TLS stream holds.
async fn write_reply(stream: &mut (impl AsyncWrite + Unpin), reply: &Reply) -> Result<()> {
    if let Some(bytes) = reply.as_contiguous() {
        stream.write_all(bytes).await?;
        stream.flush().await?;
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
    stream.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};

    use super::{
        Bytes, ClientState, Connection, InputLimits, Live, OutputBufferLimit, Reply, Unsent,
        READ_BUFFER_SIZE, UNAUTHENTICATED_QUERY_BUFFER, UNAUTHENTICATED_READ_AHEAD,
    };

    const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";
    const NOAUTH: &[u8] = b"-NOAUTH Authentication required.\r\n";

    #[test]
    fn unsent_counts_each_part_in_full_until_all_of_it_is_sent() {
        let mut unsent = Unsent::default();
        let counted = |unsent: &Unsent| unsent.counted.load(std::sync::atomic::Ordering::Acquire);
        let (a, b) = (Bytes::from(vec![b'a'; 10]), Bytes::from(vec![b'b'; 20]));
        // The socket took 4 bytes of the first part.
        unsent.keep(vec![a.slice(4..), b], &[10, 20], 4);
        assert_eq!(unsent.chunks.iter().map(Bytes::len).sum::<usize>(), 26);
        assert_eq!(counted(&unsent), 30);
        unsent.advance(5);
        assert_eq!(counted(&unsent), 30);
        unsent.advance(1);
        assert_eq!(counted(&unsent), 20);
        unsent.advance(19);
        assert_eq!(counted(&unsent), 20);
        unsent.advance(1);
        assert_eq!(counted(&unsent), 0);
        assert!(unsent.is_empty());
    }

    /// Small, so a test fills it quickly.
    fn shrink(stream: &TcpStream, option: libc::c_int) {
        use std::os::fd::AsRawFd;
        let size: libc::c_int = 4096;
        // SAFETY: a valid socket, and an option of the size given.
        let set = unsafe {
            libc::setsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                option,
                std::ptr::from_ref(&size).cast(),
                libc::socklen_t::try_from(std::mem::size_of_val(&size)).unwrap(),
            )
        };
        assert_eq!(set, 0);
    }

    /// With small socket buffers.
    async fn tls_pair() -> (Connection, tokio_rustls::client::TlsStream<TcpStream>) {
        use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["localhost".to_owned()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let server = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
            )
            .unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.der().clone()).unwrap();
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        shrink(&stream, libc::SO_SNDBUF);
        shrink(&peer, libc::SO_RCVBUF);
        let accept = tokio_rustls::TlsAcceptor::from(Arc::new(server)).accept(stream.into());
        let connect = tokio_rustls::TlsConnector::from(Arc::new(client))
            .connect(ServerName::try_from("localhost").unwrap(), peer);
        let (stream, peer) = tokio::join!(accept, connect);
        let stream = tokio_rustls::TlsStream::from(stream.unwrap());
        (Connection::new(stream), peer.unwrap())
    }

    /// The client waits for the held replies before it sends more.
    #[tokio::test]
    async fn replies_a_tls_stream_holds_are_written_while_it_reads() {
        use tokio::io::AsyncReadExt;
        let (mut conn, mut peer) = tls_pair().await;
        let reply = Bytes::from(vec![b'x'; 1024]);
        let mut written = 0;
        // Until the socket is full and the last reply is held whole.
        while !(conn.unsent.is_empty() && conn.stream.tls_pending()) {
            assert!(conn.unsent.is_empty(), "the socket took part of a reply");
            conn.write_now(std::slice::from_ref(&reply)).unwrap();
            written += reply.len();
        }
        let read = async {
            let mut got = vec![0; written];
            peer.read_exact(&mut got).await.unwrap();
            peer.write_all(PING).await.unwrap();
            peer.flush().await.unwrap();
        };
        let mut out = Vec::new();
        let ((), requests) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(read, conn.read_requests(&mut out))
        })
        .await
        .expect("the held replies were never written");
        requests.unwrap();
        assert_eq!(out.len(), 1);
    }

    #[tokio::test]
    async fn a_write_flushes_what_the_tls_stream_holds() {
        use tokio::io::AsyncReadExt;
        let (mut conn, mut peer) = tls_pair().await;
        let reply = Bytes::from(vec![b'x'; 1024]);
        let mut written = 0;
        while !conn.stream.tls_pending() {
            conn.write_now(std::slice::from_ref(&reply)).unwrap();
            written += reply.len();
        }
        assert!(conn.unsent.is_empty());
        let mut got = vec![0; written + 1];
        let (_, mut writer) = conn.split();
        let (written, read) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(writer.write_all(b"y"), peer.read_exact(&mut got))
        })
        .await
        .expect("the held bytes were never written");
        written.unwrap();
        read.unwrap();
    }

    /// Answer at least `n` requests, or until a reply passes the limit, and
    /// return how many replies stayed within it.
    async fn answer(conn: &mut Connection, n: usize) -> usize {
        let mut answered = 0;
        while answered < n {
            let mut out = Vec::new();
            conn.read_requests(&mut out).await.unwrap();
            for _ in &out {
                let mut reply = Reply::default();
                reply.extend_from_slice(NOAUTH);
                if let Err(e) = conn.input.count_reply(&reply) {
                    assert!(e.is::<OutputBufferLimit>(), "{e}");
                    return answered;
                }
                answered += 1;
            }
        }
        answered
    }

    const LIMIT: usize = 1024 * 1024;

    async fn limited_to(
        query_buffer: usize,
        authenticated: bool,
    ) -> (Connection, TcpStream, Arc<ClientState>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let live = Live::default();
        live.set_input_limits(InputLimits {
            max_bulk_len: 4 * LIMIT,
            query_buffer,
        });
        let state = Arc::new(ClientState::new(authenticated));
        let conn = Connection::with_limits(stream, Arc::new(live), Arc::clone(&state));
        (conn, peer, state)
    }

    async fn limited() -> (Connection, TcpStream, Arc<ClientState>) {
        limited_to(LIMIT, true).await
    }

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
        conn.split().0.batch_sent(0);
        // The batch out may run EXEC, so the stale queue does not count.
        let partial = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$400000\r\n";
        peer.write_all(partial).await.unwrap();
        peer.write_all(&[b'x'; 2000]).await.unwrap();
        buffer(&mut conn, partial.len() + 2000).await.unwrap();
        // It did run `EXEC`.
        state.set_queued(0);
        conn.split().0.batch_finished().unwrap();
        peer.write_all(&[b'x'; 1000]).await.unwrap();
        buffer(&mut conn, partial.len() + 3000).await.unwrap();
    }

    #[tokio::test]
    async fn a_finished_batch_checks_the_queue_with_the_buffer() {
        let (mut conn, mut peer, state) = limited().await;
        conn.split().0.batch_sent(0);
        peer.write_all(&[b'*'; 2000]).await.unwrap();
        buffer(&mut conn, 2000).await.unwrap();
        state.set_queued(LIMIT - 1000);
        assert!(conn.split().0.batch_finished().is_err());
        let mut out = Vec::new();
        assert!(conn.read_requests(&mut out).await.is_err());
    }

    #[tokio::test]
    async fn a_waiting_client_counts_the_requests_that_have_not_run() {
        for waiting in [false, true] {
            let (mut conn, mut peer, _state) = limited().await;
            let (mut reader, _) = conn.split();
            // The second batch was parsed ahead of the waiting one.
            reader.batch_sent(LIMIT / 2);
            reader.batch_sent(LIMIT / 2 - 2000);
            if waiting {
                reader.set_waiting(Some(LIMIT / 2 - 1000));
            }
            peer.write_all(&[b'*'; 4000]).await.unwrap();
            // Redis would still hold them in its query buffer.
            assert_eq!(buffer(&mut conn, 4000).await.is_err(), waiting);
        }
    }

    #[tokio::test]
    async fn a_waiting_client_counts_its_queue_though_a_batch_is_out() {
        for waiting in [false, true] {
            let (mut conn, mut peer, state) = limited().await;
            state.set_queued(LIMIT - 1000);
            let (mut reader, _) = conn.split();
            reader.batch_sent(100);
            // Held, the batch cannot run `EXEC`, so the queue stays.
            if waiting {
                reader.set_waiting(Some(0));
            }
            peer.write_all(&[b'*'; 2000]).await.unwrap();
            assert_eq!(buffer(&mut conn, 2000).await.is_err(), waiting);
        }
    }

    #[tokio::test]
    async fn a_waiting_unauthenticated_client_is_held_to_one_mib() {
        // As on the I/O-thread path, where the held batch cannot authenticate
        // the client while it waits.
        let (mut conn, mut peer, _state) = limited_to(4 * LIMIT, false).await;
        let (mut reader, _) = conn.split();
        reader.batch_sent(100);
        reader.set_waiting(Some(0));
        let writer = tokio::spawn(async move {
            let _ = peer
                .write_all(&vec![b'x'; UNAUTHENTICATED_QUERY_BUFFER + 1])
                .await;
            peer
        });
        let err = buffer(&mut conn, UNAUTHENTICATED_QUERY_BUFFER + 1)
            .await
            .unwrap_err();
        assert!(err.is::<super::QueryBufferLimit>(), "{err}");
        drop(writer.await.unwrap());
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
            reader.batch_sent(0);
            assert_eq!(reader.batch_finished().is_err(), over);
            drop(writer.await.unwrap());
        }
    }

    #[tokio::test]
    async fn an_unauthenticated_client_is_read_one_batch_at_a_time() {
        let (mut conn, _peer, state) = limited_to(LIMIT, false).await;
        let (mut reader, _) = conn.split();
        assert!(reader.may_parse());
        reader.batch_sent(0);
        // The batch out may be an `AUTH` that lifts the limits.
        assert!(!reader.may_parse());
        reader.batch_finished().unwrap();
        assert!(reader.may_parse());
        state.set_authenticated(true);
        reader.batch_sent(0);
        assert!(reader.may_parse());
    }

    #[tokio::test]
    async fn the_replies_to_one_read_may_fill_only_redis_reply_buffer() {
        // 481 replies take 16354 bytes, and 482 pass 16384.
        let (mut conn, mut peer, _state) = limited_to(LIMIT, false).await;
        let bytes = PING.repeat(482);
        peer.write_all(&bytes).await.unwrap();
        buffer(&mut conn, bytes.len()).await.unwrap();
        assert_eq!(answer(&mut conn, 482).await, 481);
    }

    #[tokio::test]
    async fn the_requests_of_one_read_are_parsed_together_up_to_an_auth() {
        let (mut conn, mut peer, _state) = limited_to(LIMIT, false).await;
        let mut bytes = PING.repeat(2);
        bytes.extend_from_slice(b"*3\r\n$4\r\nauth\r\n$1\r\nu\r\n$1\r\np\r\n");
        bytes.extend_from_slice(PING);
        peer.write_all(&bytes).await.unwrap();
        buffer(&mut conn, bytes.len()).await.unwrap();
        let mut out = Vec::new();
        let consumed = conn.read_requests(&mut out).await.unwrap();
        let names: Vec<&[u8]> = out.iter().map(super::Request::name).collect();
        assert_eq!(names, [&b"PING"[..], b"PING", b"auth"]);
        assert_eq!(out[2].offset(), 2 * PING.len());
        assert_eq!(consumed, bytes.len() - PING.len());
        conn.read_requests(&mut out).await.unwrap();
        assert_eq!(out.len(), 1);
    }

    #[tokio::test]
    async fn a_request_that_ends_in_a_later_read_starts_a_new_one() {
        let (mut conn, mut peer, _state) = limited_to(LIMIT, false).await;
        let mut bytes = PING.repeat(481);
        bytes.extend_from_slice(&PING[..6]);
        peer.write_all(&bytes).await.unwrap();
        buffer(&mut conn, bytes.len()).await.unwrap();
        assert_eq!(answer(&mut conn, 481).await, 481);
        // Redis would have written the replies before this read.
        peer.write_all(&PING[6..]).await.unwrap();
        buffer(&mut conn, PING.len()).await.unwrap();
        assert_eq!(answer(&mut conn, 1).await, 1);
    }

    #[tokio::test]
    async fn replies_the_socket_has_not_taken_count_into_the_next_read() {
        let (mut conn, mut peer, _state) = limited_to(LIMIT, false).await;
        let mut bytes = PING.repeat(481);
        bytes.extend_from_slice(&PING[..6]);
        peer.write_all(&bytes).await.unwrap();
        buffer(&mut conn, bytes.len()).await.unwrap();
        assert_eq!(answer(&mut conn, 481).await, 481);
        // The replies still wait for the socket, and Redis' reply buffer
        // empties only once it is all written.
        peer.write_all(&PING[6..]).await.unwrap();
        let (mut reader, _) = conn.split();
        reader.set_output_pending(true);
        let mut out = Vec::new();
        reader.read_requests(&mut out).await.unwrap();
        assert_eq!(out.len(), 1);
        let mut reply = Reply::default();
        reply.extend_from_slice(NOAUTH);
        let e = reader.count_reply(&reply).unwrap_err();
        assert!(e.is::<OutputBufferLimit>(), "{e}");
    }

    /// An `ECHO` request of `len` bytes in all.
    fn echo(len: usize) -> Vec<u8> {
        let framing = b"*2\r\n$4\r\nECHO\r\n$\r\n\r\n".len();
        let arg = (0..len)
            .find(|arg| framing + arg.to_string().len() + arg == len)
            .unwrap();
        format!("*2\r\n$4\r\nECHO\r\n${arg}\r\n{}\r\n", "x".repeat(arg)).into_bytes()
    }

    #[tokio::test]
    async fn a_read_that_ends_a_request_holds_only_what_follows_the_last() {
        // The first read ends 2000 bytes into the second request, so the
        // next holds those and 481 PINGs: 482 replies pass 16384 bytes.
        let (mut conn, mut peer, _state) = limited_to(LIMIT, false).await;
        let mut bytes = echo(8000);
        bytes.extend(echo(READ_BUFFER_SIZE + 2000 - 8000));
        bytes.extend(PING.repeat(481));
        peer.write_all(&bytes).await.unwrap();
        buffer(&mut conn, bytes.len()).await.unwrap();
        assert_eq!(answer(&mut conn, 483).await, 482);
    }

    #[tokio::test]
    async fn a_request_read_in_parts_starts_the_read_that_ends_it() {
        // The next read holds the last 1000 bytes of the request and 481 PINGs:
        // 482 replies pass 16384 bytes.
        let (mut conn, mut peer, _state) = limited_to(LIMIT, false).await;
        let mut bytes = echo(16000);
        let rest = bytes.split_off(15000);
        peer.write_all(&bytes).await.unwrap();
        buffer(&mut conn, bytes.len()).await.unwrap();
        let send_rest = async {
            // Once the parser waits for the end.
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let mut rest = rest;
            rest.extend(PING.repeat(481));
            peer.write_all(&rest).await.unwrap();
        };
        let (answered, ()) = tokio::join!(answer(&mut conn, 482), send_rest);
        assert_eq!(answered, 481);
    }

    #[tokio::test]
    async fn a_request_longer_than_a_read_ends_in_a_later_one() {
        // 24034 bytes, so the second read holds its last 7650 and 481
        // PINGs: 482 replies pass 16384 bytes.
        let (mut conn, mut peer, _state) = limited_to(LIMIT, false).await;
        let arg = "x".repeat(12000);
        let mut bytes =
            format!("*3\r\n$4\r\nECHO\r\n$12000\r\n{arg}\r\n$12000\r\n{arg}\r\n").into_bytes();
        assert_eq!(bytes.len(), 24034);
        bytes.extend(PING.repeat(481));
        peer.write_all(&bytes).await.unwrap();
        buffer(&mut conn, bytes.len()).await.unwrap();
        assert_eq!(answer(&mut conn, 482).await, 481);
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
        state.set_authenticated(true);
        assert!(!conn.read_ahead_full());
        buffer(&mut conn, 2 * LIMIT).await.unwrap();
        drop(writer.await.unwrap());
    }
}
