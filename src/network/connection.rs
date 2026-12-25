//! A client or replica connection, over TCP or a Unix socket: buffered request reads and reply writes.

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
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::config::Live;

use super::io_threads;
use super::net_stats::{AtomicNetClass, NetClass, NetCounts};
use super::reply::{Reply, PROTO_REPLY_CHUNK_BYTES};
use super::request::{Request, RequestParser};
use super::resp::{self, Proto, Value};
use super::socket::{self, Stream};

/// Initial and minimum free space for a read buffer. Matches Redis'
/// `PROTO_IOBUF_LEN`.
const READ_BUFFER_SIZE: usize = 16 * 1024;

/// Unparsed bytes read ahead of the requests being run, beyond which
/// `read_ahead` stops reading, so a client that pipelines faster than its
/// requests run, or does not read its replies, waits on the socket rather
/// than making the server buffer for it. A blocked or paused client is
/// read on past this: see `Input::read_ahead_limit`.
pub const MAX_READ_AHEAD: usize = 16 * 1024 * 1024;

/// `MAX_READ_AHEAD` for a client that has not authenticated, which only
/// one request is parsed for at a time. Far enough below
/// `UNAUTHENTICATED_QUERY_BUFFER` that a read which starts below it cannot
/// pass that limit, so a client is not closed for sending small requests
/// faster than they are answered, which Redis allows. One that does not
/// read its replies is still parsed for, so it is closed once they pass
/// `UNAUTHENTICATED_OUTPUT_BUFFER`.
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

/// Reply bytes a client that has not authenticated may have waiting at
/// once, as Redis' 16 KiB reply buffer: the first reply that does not fit
/// goes to its reply list, and `checkClientOutputBufferLimits` closes such
/// a client once that list holds more than 1024 bytes, which its first
/// block of at least 16 KiB always does. The buffer empties only once the
/// socket has taken all of it, so the replies to a client that does not
/// read add up across reads.
const UNAUTHENTICATED_OUTPUT_BUFFER: usize = 16 * 1024;

/// A client that has not authenticated passed
/// [`UNAUTHENTICATED_OUTPUT_BUFFER`], so it is closed at once, without the
/// reply that passed it.
#[derive(Debug, thiserror::Error)]
#[error("Client closed for overcoming of output buffer limits")]
pub struct OutputBufferLimit;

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
    /// When bytes last came from or went to the socket, by [`io_threads::clock`], as
    /// Redis' `readQueryFromClient` and `writeToClient` set
    /// `lastinteraction`, even for part of a request or reply.
    last_io: AtomicU64,
    /// Where the bytes read and written are counted, once they are.
    net: OnceLock<Arc<NetCounts>>,
    /// How the bytes read count there.
    reads: AtomicNetClass,
    /// How the bytes written count there.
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

    /// Count the bytes read and written in `counts` from now on, as
    /// `class`, unless they are counted already.
    pub fn count_net(&self, counts: Arc<NetCounts>, class: NetClass) {
        if self.net.set(counts).is_ok() {
            self.reads.replace(class);
            self.writes.replace(class);
        }
    }

    /// Count the bytes written from now on as `class`.
    pub fn count_writes_as(&self, class: NetClass) {
        self.writes.replace(class);
    }

    /// Count the bytes read from now on as `class`, and the `buffered`
    /// ones read before that are not consumed yet too.
    fn count_reads_as(&self, class: NetClass, buffered: usize) {
        let was = self.reads.replace(class);
        if let Some(counts) = self.net.get() {
            counts.reclass_read(was, class, buffered);
        }
    }

    /// `bytes` came from the socket now.
    fn read(&self, bytes: usize) {
        self.touch();
        if let Some(counts) = self.net.get() {
            counts.read(self.reads.get(), bytes);
        }
    }

    /// `bytes` went to the socket now.
    fn wrote(&self, bytes: usize) {
        self.touch();
        if let Some(counts) = self.net.get() {
            counts.wrote(self.writes.get(), bytes);
        }
    }

    /// Bytes last came from or went to the socket `ago`, as for a TLS
    /// client whose handshake, which counts for nothing, began then.
    pub fn idle_for(&self, ago: Duration) {
        let ago = u64::try_from(ago.as_nanos()).unwrap_or(u64::MAX);
        self.last_io
            .store(io_threads::clock().saturating_sub(ago), Ordering::Relaxed);
    }

    /// Bytes came from or went to the socket now.
    fn touch(&self) {
        self.last_io.store(io_threads::clock(), Ordering::Relaxed);
    }

    /// How long since bytes last came from or went to the socket.
    #[must_use]
    pub fn since_io(&self) -> Duration {
        Duration::from_nanos(
            io_threads::clock().saturating_sub(self.last_io.load(Ordering::Relaxed)),
        )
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
    stream: Stream,
    input: Input,
    /// Bytes the socket would not take yet. A client's output is written
    /// without waiting, as Redis keeps reading and running a client while
    /// its output waits: a normal client is held to no limit, as in Redis,
    /// and a subscriber, or one that has not authenticated, is closed once
    /// that output passes its limit. Sent before any other write, and
    /// while reading.
    unsent: Unsent,
}

impl Drop for Connection {
    /// Send a TLS client `close_notify` before its socket closes, as
    /// Redis' `connTLSClose` does.
    fn drop(&mut self) {
        self.stream.close_notify();
    }
}

/// The output of a [`Connection`] the socket would not take yet.
#[derive(Default)]
struct Unsent {
    /// The bytes, by reference where the reply held them so, as Redis
    /// holds a large value it sends, so a client that does not read the
    /// value it asked for many times holds no copies of it.
    chunks: VecDeque<Bytes>,
    /// The length of each part of the output in `chunks`, in order: the
    /// first in full, though the socket may have taken some of it.
    parts: VecDeque<usize>,
    /// The bytes of the first of `parts` the socket has taken.
    head_sent: usize,
    /// The sum of `parts`.
    total: usize,
    /// `total`, for a subscriber's limit and `CLIENT LIST`
    /// to count: as Redis counts a reply in full until all of it is
    /// written, whether it holds it in a reply block of its own or as a
    /// reference to the string it sends.
    counted: Arc<AtomicUsize>,
}

impl Unsent {
    fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    /// Keep `chunks`, what the socket did not take of output of which it
    /// took the first `sent` bytes, behind what is already kept. `parts`
    /// are the lengths of the parts of that output counted in full until
    /// all of each is written.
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

    /// The socket took the first `n` bytes.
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

/// `chunks` without their first `skip` bytes.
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

/// What a connection has read but not yet returned.
struct Input {
    buffer: BytesMut,
    parser: RequestParser,
    /// Bytes of empty arrays consumed by a `read_requests` call that has not
    /// returned yet. Kept here so cancelling the call loses no count.
    skipped: usize,
    /// Set to [`io_threads::clock`] whenever bytes arrive, once tracked.
    heard: Option<Arc<AtomicU64>>,
    /// Counts the bytes that arrive, once counted.
    read_count: Option<Arc<AtomicU64>>,
    /// See [`InputLimits::query_buffer`].
    query_buffer: usize,
    /// Where `proto-max-bulk-len` is read before each parse, for a
    /// client connection.
    live: Option<Arc<Live>>,
    /// Set by the command thread. The bytes queued in `MULTI` count
    /// against `query_buffer`.
    state: Arc<ClientState>,
    /// A read went past `query_buffer`, so no more requests are returned.
    over_limit: bool,
    /// The bytes of each batch an I/O thread has handed to the command
    /// thread that has not finished running, oldest first. While any are
    /// out and the client is not waiting, the bytes queued may be about to
    /// drop (for `EXEC`), so only the buffer is checked; the command
    /// thread checks the queue itself as it grows.
    batches_out: VecDeque<usize>,
    /// The latest batch out holds a request that may change the limits
    /// the next is parsed with, so it waits for the batches out to finish.
    limits_may_change: bool,
    /// While the client has not authenticated: the bytes left of the
    /// input Redis would have read in one go with the request being
    /// answered. Redis writes replies only between reads, so the replies
    /// to all the requests of one read wait together.
    read_left: usize,
    /// While the client has not authenticated: the reads Redis would have
    /// made after that one, from the bytes buffered behind it. Each is
    /// what one read from the socket took, in parts of at most
    /// `READ_BUFFER_SIZE`, as Redis' `readlen`, so requests that arrived
    /// apart are not counted as read together, though they wait to be
    /// parsed together.
    later_reads: VecDeque<usize>,
    /// Reply bytes to the requests parsed from that read so far, and to
    /// those before while replies wait for the socket, which may not pass
    /// [`UNAUTHENTICATED_OUTPUT_BUFFER`].
    read_replies: usize,
    /// Replies wait for the socket to take them. Set by the writer.
    output_pending: bool,
    /// While the client is blocked or paused, the bytes of the requests
    /// after the waiting one in its batch, which have not run: see
    /// `Input::read_ahead_limit` and `Input::update_limit`.
    waiting: Option<usize>,
    /// On the direct path, those bytes for the request about to run, as
    /// noted by the command thread, taken if it waits.
    unrun: usize,
}

/// Whether `request` may authenticate the client, so that the requests
/// after it must be parsed with the limits that follow.
fn may_authenticate(request: &Request) -> bool {
    let name = request.name();
    name.eq_ignore_ascii_case(b"auth") || name.eq_ignore_ascii_case(b"hello")
}

/// The reading end of a [`Connection`], which can read while its
/// [`Writer`] writes.
pub struct Reader<'a> {
    stream: socket::ReadHalf<'a>,
    input: &'a mut Input,
}

/// The writing end of a [`Connection`].
pub struct Writer<'a> {
    stream: socket::WriteHalf<'a>,
    state: Arc<ClientState>,
}

/// A writing end that notes in `state` each write that takes bytes, as
/// Redis' `writeToClient` sets `lastinteraction`.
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

    /// Noted too once done, as for TLS it writes what the stream held. It
    /// runs only next to a write, or while the stream holds bytes, so it
    /// notes no time the socket was idle.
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

/// Write `unsent` as the socket takes it, keeping what it counts up to
/// date, then what a TLS stream holds of it. Cancel-safe: what was
/// written is gone from `unsent`.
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
    /// A connection without input limits, such as a replica's link to its leader.
    pub fn new(stream: impl Into<Stream>) -> Self {
        Self::build(
            stream.into(),
            RequestParser::default(),
            InputLimits::UNLIMITED,
            Arc::new(ClientState::new(true)),
        )
    }

    /// A client connection that enforces the input limits `live` holds,
    /// and Redis' tighter ones while `state` says the client has not
    /// authenticated, counting the bytes queued in `state` against its
    /// query buffer limit. A new `proto-max-bulk-len` applies as in Redis:
    /// see [`RequestParser::split`].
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
                buffer: BytesMut::with_capacity(READ_BUFFER_SIZE),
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

    /// What the command thread tells this connection's reader.
    pub fn state(&self) -> &ClientState {
        &self.input.state
    }

    /// The same, shared.
    #[must_use]
    pub fn shared_state(&self) -> Arc<ClientState> {
        Arc::clone(&self.input.state)
    }

    /// The bytes of those written without waiting that the socket has
    /// not taken yet, each part counted in full until it has taken all of
    /// it, kept current as it takes them.
    #[must_use]
    pub fn unsent_len(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.unsent.counted)
    }

    /// Split into ends that can read and write at the same time.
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

    /// Read more bytes into the buffer, for `read_requests` to parse later,
    /// so a close is noticed while earlier requests still run. Never
    /// completes once the buffer is full. Cancel-safe.
    ///
    /// # Errors
    /// Returns an error once the peer closes the connection or it fails.
    pub async fn read_ahead(&mut self) -> Result<()> {
        self.input.read_ahead(&mut self.stream).await
    }

    /// Whether `read_ahead` has stopped reading: see
    /// `Input::read_ahead_limit`.
    pub fn read_ahead_full(&self) -> bool {
        self.input.full()
    }

    /// Note whether the client is blocked or paused, which lifts the
    /// read-ahead limit and counts the requests of its batch that have
    /// not run against the query buffer limit: see
    /// `Input::read_ahead_limit`.
    pub fn set_waiting(&mut self, waiting: bool) {
        let unrun = self.input.unrun;
        self.input.set_waiting(waiting.then_some(unrun));
    }

    /// Note the bytes of the requests after the one about to run in its
    /// batch, for [`set_waiting`](Self::set_waiting) to count.
    pub fn set_unrun(&mut self, unrun: usize) {
        self.input.unrun = unrun;
    }

    /// The bytes read and not yet returned by `read_requests`.
    #[must_use]
    pub fn buffered(&self) -> usize {
        self.input.buffer.len() + self.input.skipped
    }

    /// Complete once the peer closes the connection or it fails, keeping
    /// what it sends meanwhile for `read_requests`, or once the buffer is
    /// full, which it never is while the client is waiting (see
    /// `Input::read_ahead_limit`). Meanwhile
    /// writes the replies the socket did not take before, as Redis keeps
    /// writing to a client that is blocked or paused. Cancel-safe.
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

    /// Replace `out` with the complete requests currently buffered, as
    /// [`RequestParser::split`] splits them off, reading from the socket
    /// until at least one is available, and return the bytes consumed,
    /// including skipped empty arrays. Each request's `offset` is relative
    /// to the start of those bytes. Cancel-safe: the buffer only changes
    /// after a read completes.
    ///
    /// # Errors
    /// Returns an error if the connection closes or fails, or for malformed
    /// RESP (after the requests before it have been returned).
    pub async fn read_requests(&mut self, out: &mut Vec<Request>) -> Result<usize> {
        while self.has_unsent() {
            let state = Arc::clone(&self.input.state);
            self.input.output_pending = true;
            let (mut read, mut write) = self.stream.split();
            let mut write = Touching::new(&mut write, &state);
            let written = write_unsent(&mut write, &mut self.unsent);
            tokio::select! {
                // Writes first, so replies the socket can take now are not
                // counted as waiting, as Redis writes before it reads again.
                biased;
                written = written => written?,
                read = self.input.read_requests(&mut read, out) => return read,
            }
        }
        self.input.output_pending = false;
        self.input.read_requests(&mut self.stream, out).await
    }

    /// Whether replies wait for the socket: in `unsent`, or encrypted and
    /// held by a TLS stream, which only a write or flush sends.
    fn has_unsent(&self) -> bool {
        !self.unsent.is_empty() || self.stream.tls_pending()
    }

    /// Write the replies the socket did not take before, waiting as long
    /// as the client does not read.
    async fn flush_unsent(&mut self) -> Result<()> {
        // Counted down as the socket takes it, for `CLIENT LIST`.
        let mut write = Touching::new(&mut self.stream, &self.input.state);
        write_unsent(&mut write, &mut self.unsent).await
    }

    /// Write `parts` without waiting, keeping what the socket does not
    /// take in `unsent`, behind what is already there.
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

    /// Write `reply` without waiting, keeping what the socket does not take
    /// in `unsent`, behind what is already there.
    fn write_reply_now(&mut self, reply: &Reply) -> Result<()> {
        self.write_slices_now(
            &reply.io_slices(),
            |sent| reply.chunks_after(sent),
            || reply.counted_parts(),
        )
    }

    /// Write `slices` without waiting, keeping what the socket does not
    /// take, from `chunks` given the bytes it took, and counting it by
    /// `parts`, both only made then: see [`Unsent::keep`].
    fn write_slices_now(
        &mut self,
        slices: &[IoSlice<'_>],
        chunks: impl FnOnce(usize) -> Vec<Bytes>,
        parts: impl FnOnce() -> Vec<usize>,
    ) -> Result<()> {
        // Advanced on a copy, as that shortens the slices it takes from,
        // and what is kept is counted by the parts in full.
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
            if let Some(end) = resp::find_crlf(&self.input.buffer) {
                let line = self.input.buffer.split_to(end + 2);
                return Ok(std::str::from_utf8(&line[..end])?.to_owned());
            }
            self.fill_buffer().await?;
        }
    }

    /// Read the header of an RDB transfer from a leader, `$<len>\r\n`, and
    /// return `len`, the bytes of the snapshot that follow it, with no
    /// trailing CRLF.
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

    /// Read the `len` bytes of an RDB transfer whose header
    /// [`Connection::read_rdb_len`] read. Bytes after it stay buffered.
    /// `progress` is given the connection, `len` and the bytes of the
    /// transfer read, at once and after each read from the socket.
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

    /// Write the `len` bytes of an RDB transfer whose header
    /// [`Connection::read_rdb_len`] read to `file` as they arrive, as
    /// Redis' `readSyncBulkPayload` writes them to its temporary file.
    /// Bytes after it stay buffered. `progress` is told as by
    /// [`Connection::read_rdb`].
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

    /// Send a bare newline if the socket takes it now, as a Redis
    /// replica's `replicationSendNewlineToMaster` keeps its link alive
    /// while it loads a snapshot. Best effort, as there: a newline the
    /// socket does not take now is dropped, and a failure is left for the
    /// next read or write to find. Nothing is sent behind output that
    /// waits, which it would overtake.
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

    /// Write `reply` without waiting for the socket to take it: see
    /// `unsent`.
    ///
    /// # Errors
    /// Returns [`OutputBufferLimit`], writing nothing, if a client that
    /// has not authenticated passes its limit; otherwise an error if the
    /// connection fails.
    pub fn write_reply(&mut self, reply: &Reply) -> Result<()> {
        self.input.count_reply(reply)?;
        self.write_reply_now(reply)
    }

    /// Write `reply` once the socket has taken what waits before it,
    /// waiting for it to take the reply too, as before a sync, whose
    /// snapshot is written past `unsent`.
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

    /// Wait for the socket to take what waits for it, as before the
    /// connection closes after a reply.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn flush(&mut self) -> Result<()> {
        self.flush_unsent().await
    }

    /// Write `value` in RESP2, after the replies the socket did not take
    /// before, as Redis writes a client's output before closing it after an
    /// error. An error or a command is the same in either protocol.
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
        let mut read = match stream.read_buf(&mut self.buffer).await {
            // A TLS peer that closes without a `close_notify`, as most do,
            // has closed as any other.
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

    /// Set `over_limit` if the bytes held pass the query buffer limit, or,
    /// for a client that has not authenticated, Redis' tighter one.
    fn update_limit(&mut self) {
        // Both may change while a batch runs: the queue may empty, and the
        // client may authenticate, so neither is held against it then.
        // Not while it waits: the batch out is held, as Redis holds the
        // client with what it has queued and before it authenticates.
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

    /// While the client waits, the bytes of the requests split from the
    /// buffer that have not run, which Redis would still hold in its query
    /// buffer: those after the waiting one in its batch, and the batches
    /// parsed ahead of it on the I/O-thread path.
    fn unrun_held(&self) -> usize {
        self.waiting.map_or(0, |unrun| {
            self.batches_out
                .iter()
                .skip(1)
                .fold(unrun, |held, &batch| held.saturating_add(batch))
        })
    }

    /// See [`Connection::set_waiting`]. Checks the limit at once, with the
    /// requests that have not run.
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

    /// The unparsed bytes `read_ahead` reads up to, or `None` if it reads
    /// on until the query buffer limit closes the client. The one place
    /// that decides how far any client is read ahead of what it runs.
    ///
    /// A client is normally read up to `MAX_READ_AHEAD`, or, before it
    /// authenticates, `UNAUTHENTICATED_READ_AHEAD`. A client that is
    /// blocked or paused is read on, as Redis reads such a client into
    /// its query buffer and closes it only past `client-query-buffer-limit`,
    /// so a close behind what it sends is still seen. Meanwhile
    /// `update_limit` holds it to the limit it has as it waits, the
    /// tighter one if it has not authenticated, counting the requests
    /// split from the buffer that have not run.
    fn read_ahead_limit(&self) -> Option<usize> {
        if self.waiting.is_some() {
            None
        } else if self.state.authenticated() {
            Some(MAX_READ_AHEAD)
        } else {
            Some(UNAUTHENTICATED_READ_AHEAD)
        }
    }

    /// Whether `read_ahead` has stopped reading: see `read_ahead_limit`.
    fn full(&self) -> bool {
        self.read_ahead_limit()
            .is_some_and(|max| self.buffer.len() >= max)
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
        let authenticated = self.state.authenticated();
        self.parser.set_authenticated(authenticated);
        loop {
            // Read again after each wait, so a `CONFIG SET` made meanwhile
            // applies to the headers in the bytes that ended it.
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
            // request at most, and it would have written every reply
            // before the next.
            self.read_left = self.buffer.len();
            self.later_reads.clear();
            self.fill(stream).await?;
        }
    }

    /// For a client that has not authenticated, after its first request,
    /// split off those that Redis would have read with it and run in the
    /// same pass, up to one that may authenticate, which those after it
    /// wait for, as the parser splits off one at a time. Their offsets
    /// follow the `before` bytes already consumed. Return the bytes these
    /// take. A malformed request among them is reported on the next call.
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

    /// Note that a client that has not authenticated sent a request of
    /// `consumed` bytes, from the front of the buffer. Once the bytes of
    /// Redis' last read are used up, or the request runs past them, so
    /// that Redis would have read its end later, the request ends in a
    /// later read, and the replies before it count as written. The reads
    /// are those in `later_reads`.
    fn count_request(&mut self, consumed: usize) {
        if consumed <= self.read_left {
            self.read_left -= consumed;
            return;
        }
        // The bytes of the request after the last read.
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

    /// Count `reply` against the limit of a client that has not
    /// authenticated. One that has, by the request it answers too, has no
    /// such limit, as Redis checks after the command has run.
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

    /// See [`Connection::set_waiting`]: `waiting` holds the bytes of the
    /// requests after the waiting one in the oldest batch out.
    pub fn set_waiting(&mut self, waiting: Option<usize>) {
        self.input.set_waiting(waiting);
    }

    /// Whether the next batch may be parsed now. For a client that has not
    /// authenticated, only once the batches out have finished: Redis
    /// parses one request at a time for it, so a pipelined `AUTH` lifts
    /// the limits before the requests after it are parsed. Likewise after
    /// a batch that may change the limits, such as with `CONFIG SET`.
    pub fn may_parse(&self) -> bool {
        self.input.batches_out.is_empty()
            || (self.input.state.authenticated() && !self.input.limits_may_change)
    }

    /// Note that a batch of `consumed` bytes went to the command thread,
    /// which may change the bytes queued in `MULTI` while it runs.
    pub fn batch_sent(&mut self, consumed: usize) {
        self.input.batches_out.push_back(consumed);
    }

    /// Note that the command thread finished a batch, so the bytes queued
    /// in `MULTI` it set are current once no other batch is out. Checks
    /// them with the buffer again then. Fails, as every later read does,
    /// if they pass the query buffer limit.
    ///
    /// # Errors
    /// Returns [`QueryBufferLimit`] once the limit is passed.
    pub fn batch_finished(&mut self) -> Result<()> {
        self.input.batches_out.pop_front();
        self.input.update_limit();
        self.input.check_limit()
    }

    /// Note whether replies wait for the socket to take them, so a read
    /// that starts meanwhile does not empty the count of them.
    pub fn set_output_pending(&mut self, pending: bool) {
        self.input.output_pending = pending;
    }

    /// Count `reply`, before it is written, against the limit of a client
    /// that has not authenticated.
    ///
    /// # Errors
    /// Returns [`OutputBufferLimit`] if the reply takes the client past it.
    pub fn count_reply(&mut self, reply: &Reply) -> Result<()> {
        self.input.count_reply(reply)
    }

    /// From now on, set `heard` to [`io_threads::clock`] whenever bytes arrive, even
    /// ones that make no request, such as a keepalive newline.
    pub fn track_reads(&mut self, heard: Arc<AtomicU64>) {
        self.input.heard = Some(heard);
    }

    /// From now on, add to `count` the bytes that arrive.
    pub fn count_reads(&mut self, count: Arc<AtomicU64>) {
        self.input.read_count = Some(count);
    }

    /// Count the bytes read from now on as `class` in `INFO stats`, and
    /// those buffered but not consumed yet too, as Redis counts what it
    /// reads past a reply it read on its own.
    pub fn count_reads_as(&mut self, class: NetClass) {
        self.input
            .state
            .count_reads_as(class, self.input.buffer.len());
    }
}

impl Writer<'_> {
    /// Count the bytes written from now on as `class` in `INFO stats`.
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

    /// Write `reply`, telling `written` the length of each of its
    /// [counted parts](Reply::counted_parts) once all of it is written.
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
                written(bytes.len());
                return Ok(());
            }
        }
        let parts = reply.counted_parts();
        let mut parts = parts.iter().copied().peekable();
        // The bytes written past the parts already told.
        let mut sent = 0;
        let mut slices = reply.io_slices();
        let mut remaining = &mut slices[..];
        while !remaining.is_empty() {
            let n = stream.write_vectored(remaining).await?;
            if n == 0 {
                bail!("Connection closed while writing");
            }
            IoSlice::advance_slices(&mut remaining, n);
            sent += n;
            while let Some(part) = parts.next_if(|&part| part <= sent) {
                sent -= part;
                written(part);
            }
        }
        stream.flush().await?;
        Ok(())
    }
}

/// Write `reply`, then flush what a TLS stream holds of it.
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

    /// Make `stream`'s socket buffer small, so a test fills it quickly.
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

    /// A TLS connection, its socket's buffers small, and the TLS client
    /// to it.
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

    /// Replies a TLS stream encrypted and holds, as the socket took none
    /// of them, are written while the connection reads, as those in
    /// `unsent` are: the client waits for them before it sends more.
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

    /// A write through the writing end, as an I/O thread writes, is done
    /// only once the TLS stream holds none of it.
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

    /// Parse the next request of a client that has not authenticated, and
    /// count a `NOAUTH` reply to it.
    /// Answer at least `n` requests, or until a reply passes the limit,
    /// counting one reply to each as the command thread does, and return
    /// how many replies stayed within it.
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
        let live = Live::default();
        live.set_input_limits(InputLimits {
            max_bulk_len: 4 * LIMIT,
            query_buffer,
        });
        let state = Arc::new(ClientState::new(authenticated));
        let conn = Connection::with_limits(stream, Arc::new(live), Arc::clone(&state));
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
        conn.split().0.batch_sent(0);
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
        conn.split().0.batch_sent(0);
        peer.write_all(&[b'*'; 2000]).await.unwrap();
        buffer(&mut conn, 2000).await.unwrap();
        // The batch queued commands that, with the buffer, pass the limit.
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
            // The batch out holds the waiting request and those after it,
            // and the next was parsed ahead of it.
            reader.batch_sent(LIMIT / 2);
            reader.batch_sent(LIMIT / 2 - 2000);
            if waiting {
                reader.set_waiting(Some(LIMIT / 2 - 1000));
            }
            peer.write_all(&[b'*'; 4000]).await.unwrap();
            // As Redis, which has them in the query buffer still.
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
        // With its held batch out, as on the I/O-thread path: that batch
        // cannot authenticate it while it waits.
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
        // Once authenticated, the next batch is parsed while one runs.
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
        // All buffered before the first is parsed, as one read.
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
        // The rest waits until the AUTH has run.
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
        // Its end arrives while the last reply is out, as an I/O thread
        // reads ahead, but Redis would have written the replies first.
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
        // As before, but the replies still wait for the socket, as an I/O
        // thread notes: Redis' reply buffer empties only once it is all
        // written, so the next reply passes the limit.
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
        // The first 15000 bytes of a request are read before its end, so
        // the next read holds its last 1000 and 481 PINGs: 482 replies
        // pass 16384 bytes.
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
        // Its end and the PINGs arrive in one read, run in one pass.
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
        // Once authenticated, it reads on.
        state.set_authenticated(true);
        assert!(!conn.read_ahead_full());
        buffer(&mut conn, 2 * LIMIT).await.unwrap();
        drop(writer.await.unwrap());
    }
}
