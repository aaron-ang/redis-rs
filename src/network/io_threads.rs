//! Redis-style I/O threads.
//!
//! One thread runs every command. With `--io-threads N`, `N - 1` more
//! threads own the client sockets: each reads and parses requests, hands
//! them to the main thread, and writes the replies it gets back. The
//! keyspace never leaves the main thread, so it needs no locks.
//!
//! Like Redis, the two sides trade work in batches. Messages for all the
//! connections of one I/O thread queue up on the sending thread and cross
//! in a single channel send, so a thread is woken once per batch rather
//! than once per request.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::future;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::task::{Poll, Waker};
use std::time::Duration;

use ahash::RandomState;
use anyhow::{bail, Result};
use bytes::Bytes;
use tokio::{
    runtime,
    sync::{mpsc, Notify},
    task::{AbortHandle, LocalSet},
};

use crate::clock::Ticks;
use crate::config::Live;

use super::connection::{self, ClientState, Connection, OutputBufferLimit, QueryBufferLimit};
use super::net_stats::NetClass;
use super::reply::Reply;
use super::request::Request;
use super::resp::{self, ParseError, Proto, Value};
use super::socket::{StdStream, Stream};

/// A batch of parsed requests and the bytes they took, or the read error
/// that ended the connection.
type Batch = Result<(Vec<Request>, usize)>;

type ConnId = u64;

type Map<V> = HashMap<ConnId, V, RandomState>;

/// Bytes that may wait unwritten on an I/O thread before a sender that
/// pushes more waits too. Replies need no limit: a socket reads no more
/// requests while replies to it wait. A subscriber, which is read on
/// while its output waits, does not wait to push: its unwritten output
/// counts toward its own limit instead, which closes it: see `pubsub`.
const MAX_UNWRITTEN: usize = 8 * 1024 * 1024;

/// Bytes pushed or replied that are not yet written, shared by both ends
/// of a connection.
#[derive(Default)]
struct Unwritten {
    bytes: AtomicUsize,
    /// The socket task has ended, or will never start.
    closed: AtomicBool,
    drained: Notify,
}

/// Marks `Unwritten` closed and wakes its sender once dropped: when the
/// socket task ends, even by panic, or with an `Open` that never arrives.
struct SocketEnd(Arc<Unwritten>);

impl Drop for SocketEnd {
    fn drop(&mut self) {
        self.0.closed.store(true, Ordering::Release);
        self.0.drained.notify_one();
    }
}

/// How a new socket's input is limited: see [`Connection::with_limits`].
struct Input {
    limits: Arc<Live>,
    state: Arc<ClientState>,
}

/// From the command thread to an I/O thread.
enum ToIo {
    Open(ConnId, StdStream, SocketEnd, Input),
    Socket(ConnId, ToSocket),
    /// The command thread dropped the connection.
    Close(ConnId),
    /// The command thread gave up on the connection: close the socket
    /// now, even in the middle of a write.
    Abort(ConnId),
    /// The pool was dropped: end the thread and its sockets.
    Stop,
}

/// From the command thread to one socket.
enum ToSocket {
    /// The command thread took the last batch, so the next may be read.
    Credit,
    /// Replies, and the requests they answer: the requests are dropped on
    /// the I/O thread, whose cache holds their buffer's reference count.
    Reply(Reply, Vec<Request>),
    Bytes(Vec<u8>),
    /// Set this to [`clock`] whenever bytes arrive.
    TrackReads(Arc<AtomicU64>),
    /// See [`Reader::set_waiting`](connection::Reader::set_waiting).
    Waiting(Option<usize>),
    /// Count the bytes written after those queued before as this.
    CountWrites(NetClass),
}

/// From an I/O thread to the command thread.
enum ToCmd {
    Batch(ConnId, Batch),
    /// The peer closed the socket, or it failed, while batches it sent
    /// before may still be on their way.
    HungUp(ConnId),
    /// The socket closed or failed.
    Closed(ConnId),
}

/// The waker of one task on this thread.
#[derive(Default)]
struct Signal(Cell<Option<Waker>>);

impl Signal {
    fn register(&self, waker: &Waker) {
        let waker = match self.0.take() {
            Some(old) if old.will_wake(waker) => old,
            _ => waker.clone(),
        };
        self.0.set(Some(waker));
    }

    fn wake(&self) {
        if let Some(waker) = self.0.take() {
            waker.wake();
        }
    }
}

/// Messages for one task on this thread.
struct Queue<T> {
    items: RefCell<VecDeque<T>>,
    closed: Cell<bool>,
    /// For a connection's batches: the peer has gone, though batches it
    /// sent before may still be queued or on their way.
    hung_up: Cell<bool>,
    signal: Signal,
}

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Self {
            items: RefCell::default(),
            closed: Cell::new(false),
            hung_up: Cell::new(false),
            signal: Signal::default(),
        }
    }
}

impl<T> Queue<T> {
    fn push(&self, item: T) {
        self.items.borrow_mut().push_back(item);
        self.signal.wake();
    }

    fn close(&self) {
        self.closed.set(true);
        self.signal.wake();
    }

    fn hang_up(&self) {
        self.hung_up.set(true);
        self.signal.wake();
    }

    /// The next item, or `None` once the queue is closed and drained.
    /// Cancel-safe.
    async fn recv(&self) -> Option<T> {
        future::poll_fn(|cx| {
            if let Some(item) = self.items.borrow_mut().pop_front() {
                return Poll::Ready(Some(item));
            }
            if self.closed.get() {
                return Poll::Ready(None);
            }
            self.signal.register(cx.waker());
            Poll::Pending
        })
        .await
    }
}

impl Queue<Batch> {
    /// Complete once the peer has gone: the queue is closed or hung up, or
    /// holds a failed read that ends it. A malformed request does not
    /// count: as in Redis, it is answered once the requests before it run.
    /// One that passes its query buffer limit does. Cancel-safe.
    async fn gone(&self) {
        future::poll_fn(|cx| {
            if self.has_gone() {
                return Poll::Ready(());
            }
            self.signal.register(cx.waker());
            Poll::Pending
        })
        .await;
    }

    /// Whether the peer has gone, as for [`Queue::gone`]. This stays true
    /// until the connection takes the failed read, which a blocked command
    /// does not do.
    fn has_gone(&self) -> bool {
        let lost = |batch: &Batch| {
            batch
                .as_ref()
                .is_err_and(|e| e.downcast_ref::<ParseError>().is_none())
        };
        self.closed.get() || self.hung_up.get() || self.items.borrow().iter().any(lost)
    }
}

/// Messages that trigger an early send, so an I/O thread need not idle
/// while the command thread works through every other connection. Matches
/// Redis' `IO_THREAD_MAX_PENDING_CLIENTS` of 16, at two messages per client.
const MAX_BATCH: usize = 32;

/// The longest an idle thread waits for a batch before parking, while the
/// command thread is busy. The wait does not watch sockets, so requests
/// pile up and cross in larger batches, like NIC interrupt coalescing.
///
/// A spin of `s` where blocking costs `b` costs at most `1 + max(b/s, s/b)`
/// times the best choice (Karlin, Manasse, McGeoch and Owicki, SODA 1990).
/// 20 µs is the geometric midpoint of waking a core on bare metal (about
/// 2 µs) and on a KVM guest (up to 200 µs, the x86 `halt_poll_ns` default),
/// so no machine in that range does worse than 11 times the best.
const MAX_SPIN_NANOS: u64 = 20_000;

/// Whether threads wait before parking. Set by the command thread at each
/// park.
type Coalesce = Arc<AtomicBool>;

/// What the command thread's park hooks use, while it has I/O threads.
struct CmdPark {
    doorbell: Doorbell,
    coalesce: Coalesce,
}

/// Set when a batch is sent to one thread, and cleared when that thread runs
/// out of work.
type Doorbell = Arc<AtomicU64>;

/// Nanoseconds since the first call, on any thread. Two reads a few
/// instructions apart may come out in either order (see [`Ticks`]).
pub(super) fn clock() -> u64 {
    static EPOCH: LazyLock<Ticks> = LazyLock::new(Ticks::now);
    let epoch: Ticks = *EPOCH;
    u64::try_from(epoch.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn ring(doorbell: &AtomicU64) {
    // Skip the write while it is set, so a busy receiver's cache line is not
    // pulled away on every batch.
    if doorbell.load(Ordering::Relaxed) == 0 {
        doorbell.store(1, Ordering::Release);
    }
}

/// The command thread's share of time spent working, as moving averages
/// weighted 1/8 per sample, like TCP round-trip times (RFC 6298).
struct Load {
    /// When the thread last woke.
    woke: Cell<Option<u64>>,
    /// How long it worked after it last woke.
    worked: Cell<u64>,
    /// Average time worked per wake-up, in nanoseconds.
    busy: Cell<u64>,
    /// Average time between wake-ups, in nanoseconds.
    cycle: Cell<u64>,
}

thread_local! {
    static CMD_PARK: RefCell<Option<CmdPark>> = const { RefCell::new(None) };

    static LOAD: Load = const {
        Load {
            woke: Cell::new(None),
            worked: Cell::new(0),
            busy: Cell::new(0),
            cycle: Cell::new(0),
        }
    };
}

/// Before the command thread parks, set whether threads coalesce, and if
/// so, wait up to [`MAX_SPIN_NANOS`] for a batch. They coalesce while it
/// works over half the time: in M/M/1, where queueing delay equals service
/// time. Waiting does not count as work, so it cannot keep itself on.
fn before_park(park: &CmdPark) {
    let _ = LOAD.try_with(|load| {
        let doorbell = &park.doorbell;
        doorbell.store(0, Ordering::Relaxed);
        let now = clock();
        if let Some(woke) = load.woke.get() {
            load.worked.set(now.saturating_sub(woke));
        }
        let coalesce = is_busy(load.busy.get(), load.cycle.get());
        park.coalesce.store(coalesce, Ordering::Relaxed);
        if coalesce {
            spin(doorbell, now);
        }
    });
}

fn is_busy(busy: u64, cycle: u64) -> bool {
    busy > cycle / 2
}

/// Move a moving average 1/8 of the way toward `sample`.
fn average(avg: u64, sample: u64) -> u64 {
    avg - avg / 8 + sample / 8
}

/// Before an I/O thread parks, wait up to [`MAX_SPIN_NANOS`] for a batch
/// if threads coalesce.
fn before_io_park(doorbell: &AtomicU64, coalesce: &AtomicBool) {
    doorbell.store(0, Ordering::Relaxed);
    if coalesce.load(Ordering::Relaxed) {
        spin(doorbell, clock());
    }
}

/// Wait from `start` until a batch arrives or [`MAX_SPIN_NANOS`] pass,
/// yielding the core.
fn spin(doorbell: &AtomicU64, start: u64) {
    while doorbell.load(Ordering::Acquire) == 0 && clock().saturating_sub(start) < MAX_SPIN_NANOS {
        std::thread::yield_now();
    }
}

/// Fold the last wake-up into the command thread's load.
fn after_unpark() {
    let _ = LOAD.try_with(|load| {
        let now = clock();
        if let Some(woke) = load.woke.replace(Some(now)) {
            let (busy, cycle) = (load.busy.get(), load.cycle.get());
            load.busy.set(average(busy, load.worked.get()));
            load.cycle.set(average(cycle, now.saturating_sub(woke)));
        }
    });
}

/// Run `f` on the command thread's park state, if it has I/O threads.
fn with_cmd_park(f: impl FnOnce(&CmdPark)) {
    let _ = CMD_PARK.try_with(|park| {
        if let Some(park) = &*park.borrow() {
            f(park);
        }
    });
}

/// Build the runtime for the command thread, which runs
/// [`serve`](super::serve), with the park hooks above.
///
/// # Errors
/// Returns an error if the runtime cannot be built.
pub fn command_runtime() -> std::io::Result<runtime::Runtime> {
    runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_park(|| with_cmd_park(before_park))
        .on_thread_unpark(|| with_cmd_park(|_| after_unpark()))
        .build()
}

/// Messages for the other thread, sent together.
struct Outbox<T> {
    items: RefCell<Vec<T>>,
    signal: Signal,
    tx: mpsc::UnboundedSender<Vec<T>>,
    doorbell: Doorbell,
}

impl<T> Outbox<T> {
    fn new(tx: mpsc::UnboundedSender<Vec<T>>, doorbell: Doorbell) -> Self {
        Self {
            items: RefCell::default(),
            signal: Signal::default(),
            tx,
            doorbell,
        }
    }

    fn push(&self, msg: T) {
        let full = {
            let mut items = self.items.borrow_mut();
            items.push(msg);
            items.len() >= MAX_BATCH
        };
        if full {
            self.send();
        } else {
            self.signal.wake();
        }
    }

    fn send(&self) {
        let msgs = std::mem::take(&mut *self.items.borrow_mut());
        if !msgs.is_empty() {
            // If the other thread has stopped, its dispatcher reports it.
            let _ = self.tx.send(msgs);
            ring(&self.doorbell);
        }
    }
}

/// Send what was pushed to `outbox`. Runs after the tasks already ready,
/// so their messages join the same send.
async fn flush<T>(outbox: Rc<Outbox<T>>) {
    while !outbox.tx.is_closed() {
        future::poll_fn(|cx| {
            if outbox.items.borrow().is_empty() {
                outbox.signal.register(cx.waker());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        outbox.send();
    }
}

/// A client connection as the command thread sees it.
pub enum ClientConn {
    /// The command thread owns the socket.
    Direct(Box<Connection>),
    /// An I/O thread owns the socket.
    Threaded(ThreadedConn),
}

/// The reading end of a [`ClientConn`], which can read while its
/// [`ConnWriter`] writes.
pub enum ConnReader<'a> {
    Direct(connection::Reader<'a>),
    Threaded(&'a ThreadedConn),
}

/// The writing end of a [`ClientConn`].
pub enum ConnWriter<'a> {
    Direct(connection::Writer<'a>),
    Threaded(&'a ThreadedConn),
}

/// The command thread's end of a socket owned by an I/O thread.
pub struct ThreadedConn {
    id: ConnId,
    batches: Rc<Queue<Batch>>,
    link: Rc<Link>,
    unwritten: Arc<Unwritten>,
    /// See [`Connection::state`].
    state: Arc<ClientState>,
    /// The I/O thread's number, counting the command thread as 0.
    thread: usize,
    /// See [`ClientConn::set_unrun`].
    unrun: usize,
}

impl ClientConn {
    /// The number of the thread that reads the socket, as Redis'
    /// `io-thread` in `CLIENT LIST`: 0 for the command thread.
    #[must_use]
    pub fn io_thread(&self) -> usize {
        match self {
            ClientConn::Direct(_) => 0,
            ClientConn::Threaded(conn) => conn.thread,
        }
    }

    /// See [`Connection::read_requests`]. Cancel-safe.
    ///
    /// # Errors
    /// Returns an error if the connection closes or fails, or for malformed RESP.
    pub async fn read_requests(&mut self, out: &mut Vec<Request>) -> Result<usize> {
        match self {
            ClientConn::Direct(conn) => conn.read_requests(out).await,
            ClientConn::Threaded(conn) => conn.read_requests(out).await,
        }
    }

    /// Send `reply` and leave it empty, ready for the next batch.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub fn write_reply(&mut self, reply: &mut Reply) -> Result<()> {
        match self {
            ClientConn::Direct(conn) => {
                conn.write_reply(reply)?;
                // Clearing also releases shared values, so an idle connection holds none.
                reply.clear();
            }
            ClientConn::Threaded(conn) => {
                conn.send_reply(std::mem::take(reply), Vec::new())?;
            }
        }
        Ok(())
    }

    /// Send `reply`, as [`ClientConn::write_reply`], once the socket has
    /// taken it and what waits before it, as before a sync, whose snapshot
    /// is written past what waits. On the I/O-thread path it is only
    /// queued behind what waits, which the I/O thread writes in order.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_reply_waiting(&mut self, reply: &mut Reply) -> Result<()> {
        match self {
            ClientConn::Direct(conn) => {
                conn.write_reply_waiting(reply).await?;
                reply.clear();
            }
            ClientConn::Threaded(conn) => {
                conn.send_reply(std::mem::take(reply), Vec::new())?;
            }
        }
        Ok(())
    }

    /// Wait for the socket to take what waits for it, before the
    /// connection closes after a reply. The I/O thread writes what is
    /// queued before it closes the socket.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn flush(&mut self) -> Result<()> {
        match self {
            ClientConn::Direct(conn) => conn.flush().await,
            ClientConn::Threaded(_) => Ok(()),
        }
    }

    /// Send the replies for a finished batch of `requests`, leaving both
    /// empty for the next batch.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub fn finish_batch(&mut self, reply: &mut Reply, requests: &mut Vec<Request>) -> Result<()> {
        match self {
            ClientConn::Direct(_) if reply.is_empty() => Ok(()),
            ClientConn::Direct(_) => self.write_reply(reply),
            ClientConn::Threaded(conn) => {
                conn.send_reply(std::mem::take(reply), std::mem::take(requests))
            }
        }
    }

    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_value(&mut self, value: &Value) -> Result<()> {
        match self {
            ClientConn::Direct(conn) => conn.write_value(value).await,
            ClientConn::Threaded(conn) => {
                let mut buf = Vec::new();
                resp::encode_into(value, Proto::Resp2, &mut buf);
                conn.push(buf).await
            }
        }
    }

    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        match self {
            ClientConn::Direct(conn) => conn.write_all(bytes).await,
            ClientConn::Threaded(conn) => conn.push(bytes.to_vec()).await,
        }
    }

    /// Write `parts` without waiting, behind what is queued: the client is
    /// read on while the socket does not take them, as Redis does.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub fn write_now(&mut self, parts: &[Bytes]) -> Result<()> {
        match self {
            ClientConn::Direct(conn) => conn.write_now(parts),
            ClientConn::Threaded(conn) => conn.push_now(parts.concat()),
        }
    }

    /// Split into ends that can read and write at the same time. On the
    /// threaded path, the I/O thread also reads while a write waits.
    pub fn split(&mut self) -> (ConnReader<'_>, ConnWriter<'_>) {
        match self {
            ClientConn::Direct(conn) => {
                let (reader, writer) = conn.split();
                (ConnReader::Direct(reader), ConnWriter::Direct(writer))
            }
            ClientConn::Threaded(conn) => (ConnReader::Threaded(conn), ConnWriter::Threaded(conn)),
        }
    }

    /// Complete once the peer closes the connection or it fails, without
    /// losing requests it sent before. Cancel-safe.
    pub async fn closed(&mut self) {
        match self {
            ClientConn::Direct(conn) => conn.closed().await,
            ClientConn::Threaded(conn) => conn.batches.gone().await,
        }
    }

    /// See [`Connection::set_waiting`]. Call it around [`closed`](Self::closed)
    /// while the client blocks, so the peer is read on meanwhile, up to its
    /// query buffer limit.
    pub fn set_waiting(&mut self, waiting: bool) {
        match self {
            ClientConn::Direct(conn) => conn.set_waiting(waiting),
            // A connection already closed has nothing to read.
            ClientConn::Threaded(conn) => {
                let _ = conn.send(ToSocket::Waiting(waiting.then_some(conn.unrun)));
            }
        }
    }

    /// See [`Connection::set_unrun`].
    pub fn set_unrun(&mut self, unrun: usize) {
        match self {
            ClientConn::Direct(conn) => conn.set_unrun(unrun),
            ClientConn::Threaded(conn) => conn.unrun = unrun,
        }
    }

    /// See [`ClientState::set_queued`].
    pub fn set_queued(&self, bytes: usize) {
        self.state().set_queued(bytes);
    }

    /// See [`Connection::state`].
    pub fn state(&self) -> &ClientState {
        match self {
            ClientConn::Direct(conn) => conn.state(),
            ClientConn::Threaded(conn) => &conn.state,
        }
    }

    /// A check of whether the peer is known to have gone, without waiting,
    /// for a blocked command to skip a client that `closed` is about to
    /// end. On the threaded path the I/O thread has said so; a direct
    /// connection finds out only by reading, so the check says no.
    pub fn gone_check(&self) -> Box<dyn Fn() -> bool> {
        match self {
            ClientConn::Direct(_) => Box::new(|| false),
            ClientConn::Threaded(conn) => {
                let batches = Rc::clone(&conn.batches);
                Box::new(move || batches.has_gone())
            }
        }
    }

    /// A handle that does what [`abort`](Self::abort) does, for use where
    /// the connection is not at hand. The abort is sent to the I/O thread
    /// at once, not with the next flush, so the thread stops writing as
    /// soon as it reads it.
    pub fn abort_handle(&self) -> Box<dyn Fn()> {
        match self {
            ClientConn::Direct(_) => Box::new(|| {}),
            ClientConn::Threaded(conn) => {
                let (id, batches, link) =
                    (conn.id, Rc::clone(&conn.batches), Rc::clone(&conn.link));
                Box::new(move || {
                    if !batches.closed.get() {
                        link.outbox.push(ToIo::Abort(id));
                        link.outbox.send();
                    }
                })
            }
        }
    }

    /// A check of how many bytes written without waiting the socket has
    /// not taken yet, or, on the threaded path, of how many bytes pushed
    /// or replied its I/O thread has not yet written.
    pub fn unwritten_check(&self) -> Box<dyn Fn() -> usize> {
        match self {
            ClientConn::Direct(conn) => {
                let unsent = conn.unsent_len();
                Box::new(move || unsent.load(Ordering::Acquire))
            }
            ClientConn::Threaded(conn) => {
                let unwritten = Arc::clone(&conn.unwritten);
                Box::new(move || unwritten.bytes.load(Ordering::Acquire))
            }
        }
    }

    /// A check of how long since bytes last came from or went to the
    /// socket, on whichever thread reads and writes it: see
    /// [`ClientState::since_io`].
    pub fn since_io_check(&self) -> Box<dyn Fn() -> Duration> {
        let state = match self {
            ClientConn::Direct(conn) => conn.shared_state(),
            ClientConn::Threaded(conn) => Arc::clone(&conn.state),
        };
        Box::new(move || state.since_io())
    }

    /// Drop what is still queued for the socket on its I/O thread, such as
    /// a snapshot a peer that stopped reading would never take, and close
    /// it there; what the kernel already buffered is still sent. Dropping
    /// a threaded connection instead writes everything queued first. A
    /// direct connection queues nothing, so this leaves it as it is: it
    /// closes once dropped.
    pub fn abort(&mut self) {
        match self {
            // Dropping the stream closes it: nothing is queued elsewhere.
            ClientConn::Direct(_) => {}
            ClientConn::Threaded(conn) => conn.abort(),
        }
    }
}

impl ConnReader<'_> {
    /// See [`Connection::read_requests`]. Cancel-safe.
    ///
    /// # Errors
    /// Returns an error if the connection closes or fails, or for malformed RESP.
    pub async fn read_requests(&mut self, out: &mut Vec<Request>) -> Result<usize> {
        match self {
            ConnReader::Direct(reader) => reader.read_requests(out).await,
            ConnReader::Threaded(conn) => conn.read_requests(out).await,
        }
    }

    /// Return a clock, in [`clock`] nanoseconds, that is set from now on
    /// whenever bytes arrive, even ones that make no request.
    ///
    /// # Errors
    /// Returns an error if the connection is closed.
    pub fn track_reads(&mut self) -> Result<Arc<AtomicU64>> {
        let heard = Arc::new(AtomicU64::new(clock()));
        match self {
            ConnReader::Direct(reader) => reader.track_reads(Arc::clone(&heard)),
            ConnReader::Threaded(conn) => conn.send(ToSocket::TrackReads(Arc::clone(&heard)))?,
        }
        Ok(heard)
    }
}

impl ConnWriter<'_> {
    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        match self {
            ConnWriter::Direct(writer) => writer.write_all(bytes).await,
            ConnWriter::Threaded(conn) => conn.push(bytes.to_vec()).await,
        }
    }

    /// Count the bytes written after those written or queued before as
    /// `class` in `INFO stats`.
    ///
    /// # Errors
    /// Returns an error if the connection is closed.
    pub fn count_writes_as(&mut self, class: NetClass) -> Result<()> {
        match self {
            ConnWriter::Direct(writer) => writer.count_writes_as(class),
            ConnWriter::Threaded(conn) => conn.send(ToSocket::CountWrites(class))?,
        }
        Ok(())
    }
}

impl ThreadedConn {
    async fn read_requests(&self, out: &mut Vec<Request>) -> Result<usize> {
        let Some(batch) = self.batches.recv().await else {
            bail!("Connection closed");
        };
        self.link
            .outbox
            .push(ToIo::Socket(self.id, ToSocket::Credit));
        let (requests, consumed) = batch?;
        *out = requests;
        Ok(consumed)
    }

    fn send(&self, msg: ToSocket) -> Result<()> {
        // `closed` is set on the I/O thread before the queue hears of it.
        if self.batches.closed.get() || self.unwritten.closed.load(Ordering::Acquire) {
            bail!("Connection closed");
        }
        self.link.outbox.push(ToIo::Socket(self.id, msg));
        Ok(())
    }

    /// Send a reply, counted as unwritten until it is written.
    fn send_reply(&self, reply: Reply, requests: Vec<Request>) -> Result<()> {
        self.unwritten
            .bytes
            .fetch_add(reply.len(), Ordering::AcqRel);
        self.send(ToSocket::Reply(reply, requests))
    }

    /// Send bytes that answer no request, without waiting.
    fn push_now(&self, bytes: Vec<u8>) -> Result<()> {
        self.unwritten
            .bytes
            .fetch_add(bytes.len(), Ordering::AcqRel);
        self.send(ToSocket::Bytes(bytes))
    }

    /// Send bytes that answer no request, waiting while too many are unwritten.
    async fn push(&self, bytes: Vec<u8>) -> Result<()> {
        self.push_now(bytes)?;
        while self.unwritten.bytes.load(Ordering::Acquire) > MAX_UNWRITTEN {
            if self.unwritten.closed.load(Ordering::Acquire) {
                bail!("Connection closed");
            }
            self.unwritten.drained.notified().await;
        }
        Ok(())
    }
}

impl ThreadedConn {
    fn abort(&self) {
        if !self.batches.closed.get() {
            self.link.outbox.push(ToIo::Abort(self.id));
        }
    }
}

impl Drop for ThreadedConn {
    fn drop(&mut self) {
        self.link.conns.borrow_mut().remove(&self.id);
        if !self.batches.closed.get() {
            self.link.outbox.push(ToIo::Close(self.id));
        }
    }
}

/// The command thread's end of one I/O thread.
struct Link {
    outbox: Rc<Outbox<ToIo>>,
    conns: RefCell<Map<Rc<Queue<Batch>>>>,
    stopped: Cell<bool>,
}

/// Deliver each I/O-thread message to its connection.
async fn dispatch_to_conns(link: Rc<Link>, mut rx: mpsc::UnboundedReceiver<Vec<ToCmd>>) {
    while let Some(msgs) = rx.recv().await {
        let conns = link.conns.borrow();
        for msg in msgs {
            match msg {
                ToCmd::Batch(id, batch) => {
                    if let Some(batches) = conns.get(&id) {
                        if batch.as_ref().is_err_and(|e| {
                            e.is::<QueryBufferLimit>() || e.is::<OutputBufferLimit>()
                        }) {
                            // Batches read before it are not run either.
                            batches.items.borrow_mut().clear();
                        }
                        batches.push(batch);
                    }
                }
                ToCmd::HungUp(id) => {
                    if let Some(batches) = conns.get(&id) {
                        batches.hang_up();
                    }
                }
                ToCmd::Closed(id) => {
                    if let Some(batches) = conns.get(&id) {
                        batches.close();
                    }
                }
            }
        }
    }
    link.stopped.set(true);
    for batches in link.conns.borrow().values() {
        batches.close();
    }
}

/// The I/O threads, which take new connections in turn. Must be started
/// on a [`LocalSet`].
pub struct IoThreads {
    links: Vec<Rc<Link>>,
    flushes: Vec<AbortHandle>,
    next: Cell<usize>,
    next_id: Cell<ConnId>,
}

impl IoThreads {
    /// # Errors
    /// Returns an error if a thread or its runtime cannot be started.
    pub fn start(count: usize) -> Result<Self> {
        let cmd_doorbell = Doorbell::default();
        let coalesce = Coalesce::default();
        // Built first, so a failed start stops the threads already started.
        let mut pool = Self {
            links: Vec::with_capacity(count),
            flushes: Vec::with_capacity(count),
            next: Cell::new(0),
            next_id: Cell::new(0),
        };
        for i in 0..count {
            let doorbell = Doorbell::default();
            let (parked, coalescing) = (Arc::clone(&doorbell), Arc::clone(&coalesce));
            let runtime = runtime::Builder::new_current_thread()
                .enable_io()
                .on_thread_park(move || before_io_park(&parked, &coalescing))
                .build()?;
            let cmd_doorbell = Arc::clone(&cmd_doorbell);
            let (to_io, from_cmd) = mpsc::unbounded_channel();
            let (to_cmd, from_io) = mpsc::unbounded_channel();
            std::thread::Builder::new()
                .name(format!("io-thread-{}", i + 1))
                .spawn(move || {
                    LocalSet::new()
                        .block_on(&runtime, run_io_thread(from_cmd, to_cmd, cmd_doorbell));
                })?;
            let link = Rc::new(Link {
                outbox: Rc::new(Outbox::new(to_io, doorbell)),
                conns: RefCell::default(),
                stopped: Cell::new(false),
            });
            let flush = tokio::task::spawn_local(flush(Rc::clone(&link.outbox)));
            pool.flushes.push(flush.abort_handle());
            tokio::task::spawn_local(dispatch_to_conns(Rc::clone(&link), from_io));
            pool.links.push(link);
        }
        // Set last, so a failed start leaves the park hook idle.
        CMD_PARK.with(|park| {
            *park.borrow_mut() = Some(CmdPark {
                doorbell: cmd_doorbell,
                coalesce,
            });
        });
        Ok(pool)
    }

    /// Move `stream` to the next I/O thread, which reads it within the
    /// limits `limits` holds and what `state` says, and return the command thread's end
    /// of it.
    ///
    /// # Errors
    /// Returns an error if the socket cannot be moved or the thread is gone.
    pub fn assign(
        &self,
        stream: impl Into<Stream>,
        limits: Arc<Live>,
        state: Arc<ClientState>,
    ) -> Result<ClientConn> {
        let i = self.next.get();
        self.next.set((i + 1) % self.links.len());
        let link = &self.links[i];
        if link.stopped.get() {
            bail!("I/O thread {} has stopped", i + 1);
        }
        let stream = stream.into().into_std()?;
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let batches = Rc::new(Queue::default());
        link.conns.borrow_mut().insert(id, Rc::clone(&batches));
        let unwritten = Arc::new(Unwritten::default());
        let input = Input {
            limits,
            state: Arc::clone(&state),
        };
        link.outbox.push(ToIo::Open(
            id,
            stream,
            SocketEnd(Arc::clone(&unwritten)),
            input,
        ));
        Ok(ClientConn::Threaded(ThreadedConn {
            id,
            batches,
            link: Rc::clone(link),
            unwritten,
            state,
            thread: i + 1,
            unrun: 0,
        }))
    }
}

impl Drop for IoThreads {
    /// Stops the I/O threads, even while connections hold their links.
    /// Unwritten replies are dropped. Resets the park state and load.
    fn drop(&mut self) {
        for link in &self.links {
            link.outbox.push(ToIo::Stop);
            link.outbox.send();
        }
        for flush in &self.flushes {
            flush.abort();
        }
        let _ = CMD_PARK.try_with(|park| park.borrow_mut().take());
        let _ = LOAD.try_with(|load| {
            load.woke.set(None);
            load.worked.set(0);
            load.busy.set(0);
            load.cycle.set(0);
        });
    }
}

/// What the command thread sends one socket.
#[derive(Default)]
struct Inbox {
    messages: Queue<ToSocket>,
    /// Ends the socket task, even while a write is pending.
    abort: Notify,
}

type Sockets = Rc<RefCell<Map<Rc<Inbox>>>>;

/// Forgets a socket and tells the command thread it closed once dropped:
/// when its task ends, even by panic.
struct SocketTask {
    id: ConnId,
    sockets: Sockets,
    outbox: Rc<Outbox<ToCmd>>,
}

impl Drop for SocketTask {
    fn drop(&mut self) {
        self.sockets.borrow_mut().remove(&self.id);
        self.outbox.push(ToCmd::Closed(self.id));
    }
}

/// Serve the sockets the command thread sends until it stops.
async fn run_io_thread(
    mut rx: mpsc::UnboundedReceiver<Vec<ToIo>>,
    tx: mpsc::UnboundedSender<Vec<ToCmd>>,
    doorbell: Doorbell,
) {
    let outbox = Rc::new(Outbox::new(tx, doorbell));
    tokio::task::spawn_local(flush(Rc::clone(&outbox)));
    let sockets: Sockets = Rc::default();
    while let Some(msgs) = rx.recv().await {
        for msg in msgs {
            match msg {
                ToIo::Open(id, stream, end, input) => {
                    let inbox = Rc::new(Inbox::default());
                    sockets.borrow_mut().insert(id, Rc::clone(&inbox));
                    let task = SocketTask {
                        id,
                        sockets: Rc::clone(&sockets),
                        outbox: Rc::clone(&outbox),
                    };
                    tokio::task::spawn_local(async move {
                        tokio::select! {
                            () = run_socket(id, stream, input, &inbox.messages, &task.outbox, &end.0) => {}
                            () = inbox.abort.notified() => {}
                        }
                        drop(task);
                    });
                }
                ToIo::Socket(id, msg) => {
                    if let Some(inbox) = sockets.borrow().get(&id) {
                        inbox.messages.push(msg);
                    }
                }
                ToIo::Close(id) => {
                    if let Some(inbox) = sockets.borrow().get(&id) {
                        inbox.messages.close();
                    }
                }
                ToIo::Abort(id) => {
                    if let Some(inbox) = sockets.borrow().get(&id) {
                        // Stored, so it holds even before the task first polls.
                        inbox.abort.notify_one();
                    }
                }
                ToIo::Stop => return,
            }
        }
    }
}

/// What one read of a socket on its I/O thread produced.
enum Read {
    /// The next batch of requests, and the bytes they took.
    Batch(Result<usize>),
    /// Bytes buffered ahead of the batch the command thread holds.
    Ahead(Result<()>),
}

/// Serve one socket on an I/O thread until it fails or the command thread
/// drops its end.
async fn run_socket(
    id: ConnId,
    stream: StdStream,
    input: Input,
    inbox: &Queue<ToSocket>,
    outbox: &Outbox<ToCmd>,
    unwritten: &Unwritten,
) {
    let Ok(stream) = Stream::from_std(stream) else {
        return;
    };
    let mut conn = Connection::with_limits(stream, input.limits, input.state);
    let (mut reader, mut writer) = conn.split();
    // Writes wait here, so the socket is still read while one is under way:
    // a replica's acknowledgements are not held up by a long write to it.
    let to_write = Queue::default();
    // Replies queued or being written. Once the socket stops taking them,
    // requests are parsed on, as Redis keeps reading a client whose output
    // waits: a subscriber, or a client that has not authenticated, is
    // closed once its output passes its limit, as is a normal client once
    // a normal limit is set, which Redis sets none of by default. Here
    // only pushed bytes wait while more than `MAX_UNWRITTEN` are unwritten.
    let replies = Cell::new(0_usize);
    // The reply or bytes being written wait for the socket to take them.
    let stalled = Cell::new(false);
    let reply_written = Notify::new();
    let read = async {
        let mut batch = Vec::new();
        // Only the latest batch is parsed ahead; later bytes are only
        // buffered, so a close is noticed while the command thread runs it.
        let mut credit = true;
        let mut reading = true;
        let mut hung_up = false;
        loop {
            // Parse the next batch only once the command thread can take it
            // and replies have drained, or wait for a socket that will not
            // take them. Otherwise only buffer what arrives, so a close is
            // still seen: while a command blocks, before the socket stalls
            // on a reply, or after a read error. A client that has not authenticated is
            // read one batch at a time: see `may_parse`.
            let drained = replies.get() == 0;
            let parse = reading && credit && reader.may_parse() && (drained || stalled.get());
            if parse {
                reader.set_output_pending(!drained);
            }
            tokio::select! {
                // One future, as both reads need the reader.
                read = async {
                    if parse {
                        Read::Batch(reader.read_requests(&mut batch).await)
                    } else {
                        Read::Ahead(reader.read_ahead().await)
                    }
                }, if parse || !hung_up => match read {
                    Read::Batch(Err(e)) | Read::Ahead(Err(e)) if e.is::<QueryBufferLimit>() => {
                        // As Redis frees such a client, stop now, without
                        // writing what is queued: see `hold_until_dropped`.
                        outbox.push(ToCmd::Batch(id, Err(e)));
                        return false;
                    }
                    Read::Batch(read) => {
                        let msg = read.map(|consumed| (std::mem::take(&mut batch), consumed));
                        // After a read error, only replies (such as the error) remain.
                        reading = msg.is_ok();
                        credit = false;
                        if let Ok((_, consumed)) = &msg {
                            reader.batch_sent(*consumed);
                        }
                        outbox.push(ToCmd::Batch(id, msg));
                    }
                    // `read_ahead` never completes once the buffer is full.
                    Read::Ahead(Ok(())) => {}
                    Read::Ahead(Err(_)) => {
                        // Requests already buffered are still parsed and run.
                        hung_up = true;
                        outbox.push(ToCmd::HungUp(id));
                    }
                },
                () = reply_written.notified(), if replies.get() > 0 => {}
                msg = inbox.recv() => match msg {
                    Some(ToSocket::Credit) => credit = true,
                    Some(ToSocket::TrackReads(heard)) => reader.track_reads(heard),
                    // Read on past a full buffer, or stop there again.
                    Some(ToSocket::Waiting(waiting)) => reader.set_waiting(waiting),
                    Some(ToSocket::Reply(reply, requests)) => {
                        if let Err(e) = reader.count_reply(&reply) {
                            // As Redis frees such a client, stop now, without
                            // writing this reply or those queued: see
                            // `hold_until_dropped`.
                            outbox.push(ToCmd::Batch(id, Err(e)));
                            return false;
                        }
                        // Only the reply that ends a batch carries its
                        // requests, which are never empty.
                        if !requests.is_empty() {
                            if let Err(e) = reader.batch_finished() {
                                // Closed now, even if the peer already hung up
                                // and no read would report it.
                                outbox.push(ToCmd::Batch(id, Err(e)));
                                return false;
                            }
                        }
                        if !reply.is_empty() {
                            replies.set(replies.get() + 1);
                            to_write.push(ToSocket::Reply(reply, requests));
                        }
                    }
                    Some(msg) => to_write.push(msg),
                    None => {
                        // Write what is queued before closing.
                        to_write.close();
                        return true;
                    }
                },
            }
        }
    };
    let write = write_queued(
        &to_write,
        &mut writer,
        &replies,
        &stalled,
        &reply_written,
        unwritten,
    );
    tokio::pin!(write);
    // Whether to write what is queued, once reading stops first.
    match tokio::select! {
        // Reads first, so a reply queued in this pass is written in it too.
        biased;
        drain = read => Some(drain),
        () = &mut write => None,
    } {
        Some(true) => write.await,
        Some(false) => hold_until_dropped(inbox, unwritten).await,
        None => {}
    }
}

/// For a socket freed for a limit: write nothing more, but keep the socket
/// open until the command thread drops its end, so it has heard why
/// before the peer sees the close, as Redis frees the client on the thread
/// that runs its commands. A held command is not run then. Marks
/// `unwritten` closed at once, so a sender waiting for room gives up and
/// the command thread can drop its end.
async fn hold_until_dropped(inbox: &Queue<ToSocket>, unwritten: &Unwritten) {
    unwritten.closed.store(true, Ordering::Release);
    unwritten.drained.notify_one();
    while inbox.recv().await.is_some() {}
}

/// Write what the socket task queues until the queue closes or a write
/// fails, counting down `replies` and `unwritten` as they go out. Sets
/// `stalled` while a write waits for the socket to take it, and tells
/// `reply_written` when that starts, as well as when a reply is written.
async fn write_queued(
    to_write: &Queue<ToSocket>,
    writer: &mut connection::Writer<'_>,
    replies: &Cell<usize>,
    stalled: &Cell<bool>,
    reply_written: &Notify,
    unwritten: &Unwritten,
) {
    while let Some(msg) = to_write.recv().await {
        let written = match msg {
            ToSocket::Reply(reply, _requests) => {
                // Counted down part by part, as Redis frees each reply
                // block once it is written.
                let mut told = 0;
                let write = writer.write_reply_counted(&reply, |part| {
                    told += part;
                    written_out(unwritten, part);
                });
                let written = watch_stall(write, stalled, reply_written).await;
                written_out(unwritten, reply.len() - told);
                replies.set(replies.get() - 1);
                reply_written.notify_one();
                written
            }
            // A subscriber's messages, among others: a stalled write
            // lets the client be read on.
            ToSocket::Bytes(bytes) => {
                let written = watch_stall(writer.write_all(&bytes), stalled, reply_written).await;
                written_out(unwritten, bytes.len());
                written
            }
            ToSocket::CountWrites(class) => {
                writer.count_writes_as(class);
                Ok(())
            }
            // Handled as they arrive, never queued.
            ToSocket::Credit | ToSocket::TrackReads(_) | ToSocket::Waiting(_) => Ok(()),
        };
        if written.is_err() {
            return;
        }
        // Out of the write, so other sockets on this thread still get
        // their turn while this one takes write after write.
        tokio::task::consume_budget().await;
    }
}

/// Run `write`, setting `stalled` while it waits for the socket and
/// telling `stall` once that starts.
async fn watch_stall<T>(
    write: impl std::future::Future<Output = T>,
    stalled: &Cell<bool>,
    stall: &Notify,
) -> T {
    // Unconstrained, so a socket with room takes the write at once: it is
    // pending only while the socket is full.
    let write = tokio::task::unconstrained(write);
    let mut write = std::pin::pin!(write);
    let written = future::poll_fn(|cx| {
        let poll = std::future::Future::poll(write.as_mut(), cx);
        if poll.is_pending() && !stalled.replace(true) {
            stall.notify_one();
        }
        poll
    })
    .await;
    stalled.set(false);
    written
}

/// Count down `len` written bytes, waking a sender that waits for them.
fn written_out(unwritten: &Unwritten, len: usize) {
    let before = unwritten.bytes.fetch_sub(len, Ordering::AcqRel);
    if before > MAX_UNWRITTEN && before - len <= MAX_UNWRITTEN {
        unwritten.drained.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::io::AsyncReadExt;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::LocalSet;

    use super::{ClientState, IoThreads, MAX_UNWRITTEN};

    /// Bytes a peer that stops reading during a large write receives once
    /// it reads again, after the connection is dropped, aborted first if
    /// `abort`.
    fn received_after_a_stall(abort: bool) -> usize {
        const LEN: usize = 4 * MAX_UNWRITTEN;
        let runtime = super::command_runtime().unwrap();
        LocalSet::new().block_on(&runtime, async {
            let pool = IoThreads::start(1).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut peer = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let mut conn = pool
                .assign(stream, Arc::default(), Arc::new(ClientState::new(true)))
                .unwrap();
            let bytes = vec![0; LEN];
            let write = tokio::time::timeout(Duration::from_millis(200), conn.write_all(&bytes));
            assert!(write.await.is_err(), "the write finished with no reader");
            if abort {
                conn.abort();
            }
            drop(conn);
            let mut received = Vec::new();
            tokio::time::timeout(Duration::from_secs(10), peer.read_to_end(&mut received))
                .await
                .expect("the socket stayed open")
                .unwrap();
            received.len()
        })
    }

    #[test]
    fn aborting_stops_a_stalled_write() {
        // Well short of the whole write, so more than the kernel's buffers.
        assert!(received_after_a_stall(true) < 2 * MAX_UNWRITTEN);
    }

    #[test]
    fn dropping_finishes_a_stalled_write() {
        assert_eq!(received_after_a_stall(false), 4 * MAX_UNWRITTEN);
    }

    #[test]
    fn dropping_the_pool_stops_its_threads() {
        let runtime = super::command_runtime().unwrap();
        LocalSet::new().block_on(&runtime, async {
            let pool = IoThreads::start(2).unwrap();
            let links: Vec<_> = pool.links.iter().map(Rc::clone).collect();
            drop(pool);
            tokio::time::timeout(Duration::from_secs(5), async {
                while !links.iter().all(|link| link.stopped.get()) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("I/O threads still running after the pool dropped");
        });
    }

    #[test]
    fn busy_above_half_the_cycle() {
        assert!(!super::is_busy(0, 1_000));
        assert!(!super::is_busy(500, 1_000));
        assert!(super::is_busy(501, 1_000));
        assert!(super::is_busy(1_000, 1_000));
    }

    #[test]
    fn average_moves_an_eighth_toward_the_sample() {
        assert_eq!(super::average(0, 8_000), 1_000);
        assert_eq!(super::average(8_000, 0), 7_000);
        assert_eq!(super::average(4_000, 4_000), 4_000);
    }

    #[test]
    fn average_converges_to_a_steady_sample() {
        let avg = (0..100).fold(0, |avg, _| super::average(avg, 10_000));
        assert!((9_900..=10_000).contains(&avg), "{avg}");
    }
}
